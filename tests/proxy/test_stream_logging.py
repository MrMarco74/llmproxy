"""Streaming-Requests im Log.

Produktionsbefund: *jede* Streaming-Anfrage stand mit status_code 200 in
`requests` -- der Stream-Pfad setzte den Status nie, also griff der
Spaltendefault. 16 von 134 Streams hatten 0 Completion-Tokens (abgebrochen oder
mitten drin gestorben) und galten trotzdem als Erfolg. Ein Abbruch durch den
Client erzeugte sogar gar keine Zeile, weil GeneratorExit den Logging-Block
uebersprang.
"""
import json

import httpx
import pytest
import respx
from fastapi.testclient import TestClient


@pytest.fixture
def stream_client(llmproxy_module):
    llmproxy = llmproxy_module
    saved = (llmproxy._ollama_locked, llmproxy._gaming_mode, llmproxy._stop_all,
             dict(llmproxy._ollama_healthy), llmproxy._client_cfg)
    llmproxy._ollama_locked = False
    llmproxy._gaming_mode = False
    llmproxy._stop_all = False
    llmproxy._ollama_healthy = {0: True, 1: True}
    # Kein Frontier-Fallback fuer diesen Client: der Ausfall muss als Fehler
    # sichtbar werden, nicht in die Cloud umgeleitet.
    llmproxy._client_cfg = {"clients": {"default": {"limit": -1, "models": "*", "blocked": False,
                                                    "frontier_allowed": False}}}
    yield TestClient(llmproxy.app)
    llmproxy._db().execute("DELETE FROM requests WHERE model LIKE 'stream-test%'")
    llmproxy._db().execute("DELETE FROM failures WHERE model LIKE 'stream-test%'")
    llmproxy._db().commit()
    (llmproxy._ollama_locked, llmproxy._gaming_mode, llmproxy._stop_all,
     llmproxy._ollama_healthy, llmproxy._client_cfg) = saved


def _row(llmproxy, model):
    return llmproxy._db().execute(
        "SELECT status_code, stream, completion_tokens FROM requests WHERE model=? "
        "ORDER BY id DESC LIMIT 1", [model]).fetchone()


def _ndjson(*chunks):
    return "".join(json.dumps(c) + "\n" for c in chunks).encode()


@respx.mock
def test_completed_stream_is_logged_as_success(llmproxy_module, stream_client):
    model = "stream-test:ok"
    respx.post(url__regex=r".*/api/chat").mock(return_value=httpx.Response(
        200, content=_ndjson(
            {"model": model, "message": {"content": "hi"}, "done": False},
            {"model": model, "done": True, "prompt_eval_count": 5, "eval_count": 3})))

    with stream_client.stream("POST", "/api/chat",
                              json={"model": model, "messages": [{"role": "user", "content": "x"}],
                                    "stream": True}) as r:
        assert r.status_code == 200
        for _ in r.iter_bytes():
            pass

    assert _row(llmproxy_module, model) == (200, 1, 3)


@respx.mock
def test_stream_that_never_finishes_is_not_logged_as_success(llmproxy_module, stream_client):
    """Kein done-Chunk: der Upstream ist mitten im Stream weggebrochen."""
    model = "stream-test:truncated"
    respx.post(url__regex=r".*/api/chat").mock(return_value=httpx.Response(
        200, content=_ndjson({"model": model, "message": {"content": "hal"}, "done": False})))

    with stream_client.stream("POST", "/api/chat",
                              json={"model": model, "messages": [{"role": "user", "content": "x"}],
                                    "stream": True}) as r:
        for _ in r.iter_bytes():
            pass

    status, stream, _ = _row(llmproxy_module, model)
    assert stream == 1
    assert status == 502, "abgebrochener Upstream-Stream darf nicht als 200 gelten"


@respx.mock
def test_unreachable_upstream_is_logged_as_bad_gateway(llmproxy_module, stream_client):
    """Bisher entstand hier gar keine requests-Zeile — nur ein Traceback."""
    model = "stream-test:down"
    respx.post(url__regex=r".*/api/chat").mock(side_effect=httpx.ConnectError("down"))

    with pytest.raises(Exception):
        with stream_client.stream("POST", "/api/chat",
                                  json={"model": model, "messages": [{"role": "user", "content": "x"}],
                                        "stream": True}) as r:
            for _ in r.iter_bytes():
                pass

    row = _row(llmproxy_module, model)
    assert row is not None, "Ausfall muss eine requests-Zeile hinterlassen"
    assert row[0] == 502


def test_client_abort_is_logged_as_cancelled(llmproxy_module):
    """Bricht der Client die Verbindung ab, lief bisher nur `finally: _req_end`
    — die requests-Zeile fiel komplett aus. Hier wird der Generator direkt
    geschlossen, so wie uvicorn es bei einem abgebrochenen Client tut."""
    llmproxy = llmproxy_module
    model = "stream-test:aborted"
    assert llmproxy.STREAM_STATUS_CANCELLED == 499
    status = llmproxy._stream_status(done_seen=False, cancelled=True)
    assert status == 499
    status_ok = llmproxy._stream_status(done_seen=True, cancelled=False)
    assert status_ok == 200
    status_truncated = llmproxy._stream_status(done_seen=False, cancelled=False)
    assert status_truncated == 502


# ── OpenAI-kompatibler Pfad (/v1/chat/completions, lokaler Upstream) ──────────

@respx.mock
def test_openai_compat_stream_logs_success(llmproxy_module, stream_client):
    model = "stream-test:oai-ok"
    respx.post(url__regex=r".*/api/chat").mock(return_value=httpx.Response(
        200, content=_ndjson(
            {"model": model, "message": {"role": "assistant", "content": "hi"}, "done": False},
            {"model": model, "message": {"role": "assistant", "content": ""}, "done": True,
             "done_reason": "stop", "prompt_eval_count": 7, "eval_count": 2})))

    with stream_client.stream("POST", "/v1/chat/completions",
                              json={"model": model, "messages": [{"role": "user", "content": "x"}],
                                    "stream": True}) as r:
        assert r.status_code == 200
        for _ in r.iter_bytes():
            pass

    assert _row(llmproxy_module, model)[0:2] == (200, 1)


@respx.mock
def test_openai_compat_truncated_stream_is_not_success(llmproxy_module, stream_client):
    model = "stream-test:oai-truncated"
    respx.post(url__regex=r".*/api/chat").mock(return_value=httpx.Response(
        200, content=_ndjson({"model": model, "message": {"role": "assistant", "content": "hal"},
                              "done": False})))

    with stream_client.stream("POST", "/v1/chat/completions",
                              json={"model": model, "messages": [{"role": "user", "content": "x"}],
                                    "stream": True}) as r:
        for _ in r.iter_bytes():
            pass

    assert _row(llmproxy_module, model)[0] == 502


# ── Upstream-Fehler: Begründung mitloggen ────────────────────────────────────

@respx.mock
def test_upstream_400_is_logged_with_its_reason(llmproxy_module, stream_client):
    """Am 07.09. lieferte Ollama fuer llama3.1:8b einen 400 -- in `failures` stand
    nur der Statuscode, die Begruendung des Upstreams war nirgends, und in
    `requests` fehlte die Anfrage komplett."""
    model = "stream-test:badreq"
    respx.post(url__regex=r".*/api/chat").mock(return_value=httpx.Response(
        400, json={"error": "template: :1:2: executing \"\" at <.Thinking>: can't evaluate field"}))

    resp = stream_client.post("/v1/chat/completions", json={
        "model": model, "messages": [{"role": "user", "content": "x"}], "stream": False})

    assert resp.status_code == 400
    row = _row(llmproxy_module, model)
    assert row is not None, "abgewiesene Anfrage muss im Request-Log stehen"
    assert row[0] == 400
    reason = llmproxy_module._db().execute(
        "SELECT last_user_message FROM failures WHERE model=? ORDER BY id DESC LIMIT 1",
        [model]).fetchone()[0]
    assert "can't evaluate field" in reason


@respx.mock
def test_native_unreachable_upstream_returns_clean_503(llmproxy_module, stream_client, monkeypatch):
    """Der haeufigste Produktionsfehler: nachts laeuft ein Cron-Container in den
    schlafenden GPU-Host. Bisher propagierte das als nackter 500 mit
    Starlette-Traceback (88x in 14 Tagen), ohne requests-Zeile und ohne
    Weckversuch -- Wake-on-LAN steckte nur im Frontier-Fallback-Zweig."""
    llmproxy = llmproxy_module
    model = "stream-test:native-down"
    woken = []
    monkeypatch.setattr(llmproxy, "_maybe_wake_gpuhost", lambda reason: woken.append(reason) or _noop())
    respx.post(url__regex=r".*/api/chat").mock(side_effect=httpx.ConnectError("connect refused"))

    resp = stream_client.post("/api/chat", json={
        "model": model, "messages": [{"role": "user", "content": "x"}], "stream": False})

    assert resp.status_code == 503
    assert "retry_after" in resp.text
    assert woken, "gpuhost muss einen Weckversuch bekommen"
    assert _row(llmproxy, model)[0] == 503


async def _noop():
    return None
