"""Pro-Client-Logging: Inhalte abschalten, alle Logs eines Clients loeschen,
Log-Analyse mit lokalem Modell (/admin/log/analyze)."""
import pytest
from fastapi.testclient import TestClient


@pytest.fixture
def admin_client(llmproxy_module):
    return TestClient(llmproxy_module.app), {"X-Admin-Token": llmproxy_module._ADMIN_TOKEN}


@pytest.fixture(autouse=True)
def _restore(llmproxy_module, monkeypatch):
    lp = llmproxy_module
    # GPU-Reservierungen sind nicht Thema hier (Tabelle fehlt bei Einzellauf)
    monkeypatch.setattr(lp, "_benchmark_blocks", lambda request: None)
    saved = (lp._client_cfg, dict(lp._logging_cfg), dict(lp._audit_cfg), lp._model_catalog)
    lp._client_cfg = {"clients": {
        "default": {"limit": -1, "models": "*", "blocked": False},
        "geheim": {"limit": -1, "models": "*", "blocked": False, "logging": False},
        "offen": {"limit": -1, "models": "*", "blocked": False},
    }}
    lp._logging_cfg["enabled"] = True
    yield
    lp._client_cfg, lp._logging_cfg, lp._audit_cfg, lp._model_catalog = saved
    for t in ("requests", "failures", "guardrail_events"):
        lp._db().execute(f"DELETE FROM {t}")  # nosec B608 - Tabellenname aus fester Liste
    lp._db().commit()


def _texts(lp, token):
    return lp._db().execute(
        "SELECT prompt_text, response_text, total_tokens FROM requests WHERE token_name = ?", [token]).fetchone()


def test_client_logging_false_strips_content_but_keeps_metrics(llmproxy_module):
    lp = llmproxy_module
    for tok in ("geheim", "offen"):
        lp._db_insert_request(token_name=tok, model="m", total_tokens=42,
                              prompt_text="pw=hunter2", response_text="ok")
    assert _texts(lp, "geheim") == (None, None, 42)
    assert _texts(lp, "offen") == ("pw=hunter2", "ok", 42)


def test_client_logging_false_blanks_failure_message_and_guardrail_snippet(llmproxy_module):
    lp = llmproxy_module
    lp._db_log_failure(model="m", client_ip="1.2.3.4", token_name="geheim", endpoint="/api/chat",
                       status_code=500, failure_reason="x", last_user_message="pw=hunter2")
    lp._record_violation("geheim", "1.2.3.4", {"action": "log", "pattern": "pw"}, "pw=hunter2")
    msg = lp._db().execute("SELECT last_user_message FROM failures WHERE token_name='geheim'").fetchone()[0]
    snip = lp._db().execute("SELECT snippet FROM guardrail_events WHERE token_name='geheim'").fetchone()[0]
    assert msg == "" and snip == ""


def test_unknown_client_follows_default(llmproxy_module):
    lp = llmproxy_module
    assert lp._content_logging_enabled("unbekannt") is True
    lp._client_cfg["clients"]["default"]["logging"] = False
    assert lp._content_logging_enabled("unbekannt") is False


def test_delete_client_logs_requires_confirm_and_only_hits_that_client(llmproxy_module, admin_client):
    lp = llmproxy_module
    client, headers = admin_client
    for tok in ("offen", "offen", "anderer"):
        lp._db_insert_request(token_name=tok, model="m", prompt_text="hallo")
    r = client.post("/admin/clients/offen/logs/delete", headers=headers, json={})
    assert r.status_code == 400
    r = client.post("/admin/clients/offen/logs/delete", headers=headers, json={"confirm": "offen"})
    assert r.json()["deleted"]["requests"] == 2
    left = lp._db().execute("SELECT token_name FROM requests").fetchall()
    assert left == [("anderer",)]


def test_delete_client_logs_needs_admin(llmproxy_module):
    client = TestClient(llmproxy_module.app)
    r = client.post("/admin/clients/offen/logs/delete", json={"confirm": "offen"})
    assert r.status_code in (401, 403)


def test_analyze_uses_keywords_and_cites_only_seen_ids(llmproxy_module, admin_client, monkeypatch):
    lp = llmproxy_module
    client, headers = admin_client
    lp._model_catalog = {0: {"lokal:1b"}}
    lp._audit_cfg["model"] = "lokal:1b"
    lp._db_insert_request(token_name="offen", model="m", prompt_text="Das TLS-Zertifikat ist abgelaufen")
    lp._db_insert_request(token_name="offen", model="m", prompt_text="Rezept fuer Kuchen")
    lp._db_insert_request(token_name="anderer", model="m", prompt_text="Zertifikat von jemand anderem")
    hit = lp._db().execute("SELECT id FROM requests WHERE prompt_text LIKE 'Das TLS%'").fetchone()[0]

    calls = []

    async def fake_chat(url, model, prompt, think=None, read_timeout=180.0):
        calls.append(prompt)
        if len(calls) == 1:
            return '["Zertifikat", "certificate"]'
        assert "Kuchen" not in prompt and "jemand anderem" not in prompt
        return f"- Abgelaufenes Zertifikat in #{hit}, ausgedacht #999999"
    monkeypatch.setattr(lp, "_local_chat", fake_chat)

    r = client.post("/admin/log/analyze", headers=headers,
                    json={"token_name": "offen", "question": "Wann ging es um Zertifikate?"})
    body = r.json()
    assert body["ok"] is True
    assert body["keywords"] == ["Zertifikat", "certificate"]
    assert body["cited_ids"] == [hit]
    assert body["fallback_recent"] is False


def test_analyze_falls_back_to_recent_when_nothing_matches(llmproxy_module, admin_client, monkeypatch):
    lp = llmproxy_module
    client, headers = admin_client
    lp._model_catalog = {0: {"lokal:1b"}}
    lp._audit_cfg["model"] = "lokal:1b"
    lp._db_insert_request(token_name="offen", model="m", prompt_text="irgendwas")

    async def fake_chat(url, model, prompt, think=None, read_timeout=180.0):
        return "kein json" if think is False else "nichts passend"
    monkeypatch.setattr(lp, "_local_chat", fake_chat)

    body = client.post("/admin/log/analyze", headers=headers,
                       json={"token_name": "offen", "question": "Quantenphysik"}).json()
    assert body["ok"] is True
    assert body["keywords"] == ["Quantenphysik"]  # Rueckfall ohne Modell-JSON
    assert body["fallback_recent"] is True
