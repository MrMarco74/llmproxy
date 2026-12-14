"""GPU-Reservierung art "benchmark": der Ersteller misst ungestoert, alle anderen
bekommen 503; Frontier bleibt offen; ComfyUI startet nicht."""
import asyncio
import json

import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient
from starlette.requests import Request


def _request(method="POST", headers=None, body=None, ip="9.9.9.9", path="/api/chat"):
    raw = json.dumps(body or {}).encode()

    async def receive():
        return {"type": "http.request", "body": raw, "more_body": False}

    return Request({"type": "http", "method": method, "path": path, "query_string": b"",
                    "headers": [(k.lower().encode(), v.encode()) for k, v in (headers or {}).items()],
                    "client": (ip, 1)}, receive=receive)


A = {"Authorization": "Bearer tok-bench"}
B = {"Authorization": "Bearer tok-other"}


@pytest.fixture(autouse=True)
def _state(llmproxy_module, monkeypatch):
    mod = llmproxy_module
    monkeypatch.setattr(mod, "_token_map", {"tok-bench": "bench", "tok-other": "other"})
    monkeypatch.setattr(mod, "_ollama_locked", False)
    mod._db_init()

    def clear():
        mod._db().execute("DELETE FROM gpu_reservations")
        mod._db().commit()

    clear()
    yield
    clear()


def _reserve(mod, headers=A, art="benchmark", ip="1.1.1.1", dauer=5):
    body = {"name": "llmbenchy", "art": art, "dauer_min": dauer}
    return asyncio.run(mod.create_gpu_reservation(_request(headers=headers, body=body, ip=ip)))


def _guard(mod, headers, ip="9.9.9.9", model="qwen3:14b"):
    asyncio.run(mod._guard_ollama_lock(_request(headers=headers, body={"model": model}, ip=ip)))


def test_blocks_others_but_not_holder(llmproxy_module):
    mod = llmproxy_module
    _reserve(mod)
    _guard(mod, A)
    _guard(mod, {}, ip="1.1.1.1")   # Modul ohne Token auf demselben Rechner
    with pytest.raises(HTTPException) as exc:
        _guard(mod, B)
    assert exc.value.status_code == 503
    assert "created_ip" not in exc.value.detail["reservation"]


def test_frontier_still_allowed(llmproxy_module, frontier_model):
    _reserve(llmproxy_module)
    _guard(llmproxy_module, B, model=frontier_model)


@pytest.mark.parametrize("path", ["/v1/chat/completions", "/v1/completions", "/api/chat", "/v1/embeddings"])
def test_routes_blocked(llmproxy_module, path):
    mod = llmproxy_module
    _reserve(mod)
    r = TestClient(mod.app).post(path, headers=B, json={"model": "qwen3:14b", "messages": []})
    assert r.status_code == 503, r.text
    assert r.json()["detail"]["gpu_reserved"] is True


def test_llm_port_routes(llmproxy_module):
    c = TestClient(llmproxy_module.app)
    res = c.post("/gpu/reservations", headers=A, json={"name": "x", "art": "benchmark", "dauer_min": 5}).json()
    assert c.get("/gpu/reservations", headers=A).json()["fremde_anfragen"] == 0
    assert c.patch(f"/gpu/reservations/{res['id']}", headers=B, json={"dauer_min": 5}).status_code == 404
    assert c.patch(f"/gpu/reservations/{res['id']}", headers=A, json={"dauer_min": 99}).status_code == 400
    assert c.patch(f"/gpu/reservations/{res['id']}", headers=A, json={"dauer_min": 15}).json()["end_ts"] > res["end_ts"]
    assert c.delete(f"/gpu/reservations/{res['id']}", headers=A).status_code == 200
    _guard(llmproxy_module, B)


def test_exclusive(llmproxy_module):
    _reserve(llmproxy_module)
    for kw in ({"headers": B}, {"headers": B, "art": "frei"}):
        with pytest.raises(HTTPException) as exc:
            _reserve(llmproxy_module, **kw)
        assert exc.value.status_code == 409


def test_no_comfy_start(llmproxy_module):
    _reserve(llmproxy_module)
    with pytest.raises(HTTPException) as exc:
        asyncio.run(llmproxy_module._comfy_ensure_running())
    assert exc.value.detail["gpu_reserved"] is True
