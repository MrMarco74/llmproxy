"""GPU-Wechsel zwischen LLM und ComfyUI: Warten statt 503 (gpu_wait_s), frueh
entladen, laufende Antworten auslaufen lassen, Ergebnisse nach dem Entladen."""
import asyncio
import json
import time

import httpx
import pytest
from fastapi import HTTPException
from starlette.requests import Request

EMPTY = {"queue_running": [], "queue_pending": []}


def _request(path="/api/chat", method="POST", token=None, query="", body=None) -> Request:
    headers = [(b"authorization", f"Bearer {token}".encode())] if token else []

    async def receive():
        await asyncio.sleep(3600)
    req = Request({"type": "http", "method": method, "path": path, "query_string": query.encode(),
                   "headers": headers, "client": ("9.9.9.9", 1)}, receive)
    req._body = json.dumps(body or {"model": "qwen"}).encode()
    return req


@pytest.fixture
def mod(llmproxy_module, monkeypatch, tmp_path):
    m = llmproxy_module
    m._db_init()
    calls = []

    async def agent(path):
        calls.append(path)
        return {"status": "ok", "killed": [1]}

    async def no_evict(tag=""):
        calls.append("evict")
        return []
    monkeypatch.setattr(m, "_gpu_agent_post", agent)
    monkeypatch.setattr(m, "_evict_loaded_models", no_evict)
    monkeypatch.setattr(m, "COMFY_CACHE_DIR", tmp_path / "cache")
    monkeypatch.setattr(m, "_client_cfg", {"clients": {"agent": {"gpu_wait_s": 30}, "alt": {}, "zweit": {"gpu_wait_s": 30}}})
    monkeypatch.setattr(m, "_comfyui_cfg", {"autostart": True, "idle_unload_s": 600, "start_timeout_s": 5,
                                            "wait_unload_grace_s": 20, "drain_max_s": 5})
    for attr in ("_ollama_locked", "_ollama_lock_auto", "_comfy_busy", "_gaming_mode", "_stop_all"):
        monkeypatch.setattr(m, attr, False)
    monkeypatch.setattr(m, "_comfy_last_activity", time.monotonic())
    monkeypatch.setattr(m, "_llm_gpu_waiting", 0)
    monkeypatch.setattr(m, "_active_requests", {})
    monkeypatch.setattr(m, "_comfy_pending", {})
    monkeypatch.setattr(m, "_comfy_start_lock", asyncio.Lock())
    monkeypatch.setitem(m._token_map, "t-agent", "agent")
    monkeypatch.setitem(m._token_map, "t-alt", "alt")
    monkeypatch.setitem(m._token_map, "t-zweit", "zweit")
    m._comfy_set_running(False)
    m.calls = calls
    yield m
    m._comfy_set_running(False)
    for table in ("comfy_jobs", "comfy_outputs"):
        m._db().execute(f"DELETE FROM {table}")
    m._db().execute("DELETE FROM requests WHERE comfy_prompt_id IS NOT NULL")
    m._db().commit()


def _lock(m, auto=True):
    m._ollama_locked, m._ollama_lock_auto = True, auto


def _guard_while_unlocking(m, token):
    async def run():
        async def unlock():
            await asyncio.sleep(0.2)
            m._ollama_locked = False
        task = asyncio.ensure_future(unlock())
        try:
            await m._guard_ollama_lock(_request(token=token))
        finally:
            task.cancel()
    asyncio.run(run())


# ── Schritt 2 ─────────────────────────────────────────────────────────────────

def test_waits_for_comfy_lock(mod):
    _lock(mod)
    _guard_while_unlocking(mod, "t-agent")
    assert mod._llm_gpu_waiting == 0


def test_without_setting_503_at_once(mod):
    _lock(mod)
    with pytest.raises(HTTPException) as exc:
        _guard_while_unlocking(mod, "t-alt")
    assert exc.value.status_code == 503


@pytest.mark.parametrize("auto,gaming", [(False, False), (True, True)])
def test_no_wait_on_manual_lock_or_gaming(mod, auto, gaming):
    _lock(mod, auto)
    mod._gaming_mode = gaming
    t0 = time.monotonic()
    with pytest.raises(HTTPException):
        asyncio.run(mod._guard_ollama_lock(_request(token="t-agent")))
    assert time.monotonic() - t0 < 0.5


def test_503_after_wait_expires(mod):
    _lock(mod)
    mod._client_cfg["clients"]["agent"]["gpu_wait_s"] = 0.5
    with pytest.raises(HTTPException) as exc:
        asyncio.run(mod._guard_ollama_lock(_request(token="t-agent")))
    assert exc.value.status_code == 503 and mod._llm_gpu_waiting == 0


# ── Schritt 3 ─────────────────────────────────────────────────────────────────

def _tick(m, queue=EMPTY, history=None, files=None):
    def handler(req):
        if req.url.path == "/queue":
            return httpx.Response(200, json=queue)
        if req.url.path.startswith("/history/"):
            pid = req.url.path.rsplit("/", 1)[-1]
            return httpx.Response(200, json={pid: history[pid]} if history and pid in history else {})
        if req.url.path == "/view":
            data = (files or {}).get(req.url.params["filename"])
            return httpx.Response(200 if data else 404, content=data or b"",
                                  headers={"content-type": "image/png"})
        return httpx.Response(404)

    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as c:
            await m._comfy_tick(c)
    asyncio.run(run())


def _idle(m, seconds, waiting):
    m._comfy_set_running(True)
    _lock(m)
    m._comfy_last_activity = time.monotonic() - seconds
    m._llm_gpu_waiting = waiting


def test_waiting_llm_unloads_after_grace(mod):
    _idle(mod, 25, waiting=1)
    _tick(mod)
    assert "/comfyui/stop" in mod.calls and not mod._comfy_running and not mod._ollama_locked


@pytest.mark.parametrize("seconds,waiting", [(5, 1), (25, 0)])
def test_no_early_unload(mod, seconds, waiting):
    _idle(mod, seconds, waiting)
    _tick(mod)
    assert "/comfyui/stop" not in mod.calls


def test_no_early_unload_with_comfyui_reservation(mod, monkeypatch):
    _idle(mod, 25, waiting=1)
    monkeypatch.setattr(mod, "_gpu_reservation_active", lambda art: {"name": "x"} if art == "comfyui" else None)
    _tick(mod)
    assert "/comfyui/stop" not in mod.calls


# ── Schritt 4 ─────────────────────────────────────────────────────────────────

def test_start_drains_running_answers_before_evicting(mod, monkeypatch):
    async def ready():
        return "/comfyui/start" in mod.calls
    monkeypatch.setattr(mod, "_comfy_ready", ready)
    mod._active_requests[1] = {"endpoint": "/api/chat"}
    seen = []

    async def run():
        task = asyncio.ensure_future(mod._comfy_ensure_running())
        await asyncio.sleep(0.3)
        seen.append((mod._ollama_locked, list(mod.calls)))
        mod._active_requests.clear()
        await task
    asyncio.run(run())
    assert seen == [(True, [])]            # gesperrt, aber weder evictet noch gestartet
    assert mod.calls == ["evict", "/comfyui/start"]


# ── Schritt 5 ─────────────────────────────────────────────────────────────────

HIST = {"p1": {"status": {"status_str": "success"},
               "outputs": {"9": {"images": [{"filename": "a.png", "subfolder": "", "type": "output"}]}}}}


def _render(m, token):
    m._comfy_job_save("p1", {"prompt": {}}, token, "1.2.3.4")
    m._comfy_pending["p1"] = {"model": "comfyui", "token_name": token, "client_ip": "1.2.3.4",
                              "t_submit": time.time() - 40}
    m._comfy_set_running(True)
    _tick(m, history=HIST, files={"a.png": b"PNG"})
    m._comfy_set_running(False)


def _get(m, path, token, query=""):
    return asyncio.run(m.comfy_passthrough(
        _request(path="/" + path, method="GET", token=token, query=query), path))


def test_results_survive_unload(mod):
    _render(mod, "agent")
    assert json.loads(_get(mod, "history/p1", "t-agent").body) == HIST
    assert json.loads(_get(mod, "api/queue", "t-agent").body) == EMPTY
    assert json.loads(_get(mod, "history", "t-agent").body) == HIST
    assert json.loads(_get(mod, "history", "t-zweit").body) == {}
    view = _get(mod, "view", "t-agent", "filename=a.png&type=output")
    assert open(view.path, "rb").read() == b"PNG"


@pytest.mark.parametrize("owner,token", [("alt", "t-alt"), ("agent", "t-alt"), ("agent", "t-zweit")])
def test_no_cache_without_setting_or_for_others(mod, owner, token):
    _render(mod, owner)
    for path in ("history/p1", "view"):
        with pytest.raises(HTTPException) as exc:
            _get(mod, path, token, "filename=a.png")
        assert exc.value.status_code == 503


def test_cache_prune_by_size(mod):
    mod._comfyui_cfg["cache_max_mb"] = 0
    _render(mod, "agent")
    assert list(mod.COMFY_CACHE_DIR.iterdir()) == []
