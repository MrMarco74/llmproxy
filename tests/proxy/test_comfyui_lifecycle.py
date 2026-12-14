"""ComfyUI on-demand lifecycle in proxy/llmproxy.py: token auth on the ComfyUI
port, render accounting from /history, Ollama lock while ComfyUI holds the
GPU, and the idle unload that frees the whole VRAM again.

_comfy_tick() gets an httpx client backed by a MockTransport (the fake
ComfyUI); the gpu-agent is stubbed via _gpu_agent_post.
"""
import asyncio
import time

import httpx
import pytest
from fastapi import HTTPException
from starlette.requests import Request


def _request(headers: dict | None = None, query: str = "") -> Request:
    scope = {
        "type": "http", "method": "GET", "path": "/", "query_string": query.encode(),
        "headers": [(k.lower().encode(), v.encode()) for k, v in (headers or {}).items()],
        "client": ("9.9.9.9", 12345),
    }
    return Request(scope)


def _comfy(queue: dict | None, history: dict | None = None) -> httpx.AsyncClient:
    """Fake ComfyUI. queue=None means unreachable."""
    def handler(req: httpx.Request) -> httpx.Response:
        if queue is None:
            raise httpx.ConnectError("down", request=req)
        if req.url.path == "/queue":
            return httpx.Response(200, json=queue)
        if req.url.path.startswith("/history/"):
            pid = req.url.path.rsplit("/", 1)[-1]
            return httpx.Response(200, json={pid: history[pid]} if history and pid in history else {})
        return httpx.Response(404)
    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


def _tick(mod, client):
    async def _run():
        async with client:
            await mod._comfy_tick(client)
    asyncio.run(_run())


@pytest.fixture(autouse=True)
def _state(llmproxy_module, monkeypatch):
    mod = llmproxy_module
    saved = (mod._ollama_locked, mod._ollama_lock_auto, mod._comfy_running, mod._comfy_busy,
             mod._comfy_last_activity, dict(mod._comfy_pending), mod._comfyui_cfg)
    mod._ollama_locked, mod._ollama_lock_auto = False, False
    mod._comfy_set_running(False)
    mod._comfy_pending.clear()
    mod._comfyui_cfg = {"autostart": True, "idle_unload_s": 600, "start_timeout_s": 5}
    mod._comfy_last_activity = time.monotonic()
    calls = []

    async def fake_agent(path):
        calls.append(path)
        return {"status": "stopped", "killed": [1]}
    monkeypatch.setattr(mod, "_gpu_agent_post", fake_agent)
    yield calls
    # The DB is shared across the whole session: drop the render rows this
    # module wrote, or later tests reading `requests` pick them up.
    mod._db().execute("DELETE FROM requests WHERE comfy_prompt_id IS NOT NULL")
    mod._db().commit()
    (mod._ollama_locked, mod._ollama_lock_auto, running, mod._comfy_busy,
     mod._comfy_last_activity, pending, mod._comfyui_cfg) = saved
    mod._comfy_set_running(running)
    mod._comfy_pending.clear()
    mod._comfy_pending.update(pending)


@pytest.fixture
def client_token(llmproxy_module):
    llmproxy_module._token_map["tok-comfy"] = "comfy-client"
    yield "tok-comfy"
    llmproxy_module._token_map.pop("tok-comfy", None)


# ── auth ──────────────────────────────────────────────────────────────────────

def test_token_required(llmproxy_module):
    with pytest.raises(HTTPException) as exc:
        llmproxy_module._comfy_token(_request())
    assert exc.value.status_code == 401


def test_unknown_token_rejected(llmproxy_module):
    with pytest.raises(HTTPException) as exc:
        llmproxy_module._comfy_token(_request({"Authorization": "Bearer nope"}))
    assert exc.value.status_code == 401


@pytest.mark.parametrize("headers,query", [
    ({"Authorization": "Bearer tok-comfy"}, ""),
    ({}, "token=tok-comfy"),
    ({"Cookie": "llmproxy_comfy_token=tok-comfy"}, ""),
])
def test_token_sources(llmproxy_module, client_token, headers, query):
    assert llmproxy_module._comfy_token(_request(headers, query)) == ("comfy-client", "tok-comfy")


def test_token_not_forwarded_upstream(llmproxy_module):
    req = _request({}, "token=tok-comfy&clientId=abc")
    assert llmproxy_module._comfy_params(req) == [("clientId", "abc")]


def test_gaming_mode_blocks(llmproxy_module, client_token, monkeypatch):
    monkeypatch.setattr(llmproxy_module, "_gaming_mode", True)
    with pytest.raises(HTTPException) as exc:
        llmproxy_module._comfy_guard(_request({"Authorization": "Bearer tok-comfy"}))
    assert exc.value.status_code == 503


# ── accounting ────────────────────────────────────────────────────────────────

def test_model_name_from_workflow(llmproxy_module):
    body = {"prompt": {"3": {"class_type": "KSampler", "inputs": {"seed": 1}},
                       "4": {"class_type": "CheckpointLoaderSimple",
                             "inputs": {"ckpt_name": "sdxl\\juggernaut_v9.safetensors"}}}}
    assert llmproxy_module._comfy_model_name(body) == "comfyui:juggernaut_v9"
    gguf = {"prompt": {"1": {"class_type": "UnetLoaderGGUF", "inputs": {"unet_name": "flux1-dev-Q6_K.gguf"}}}}
    assert llmproxy_module._comfy_model_name(gguf) == "comfyui:flux1-dev-Q6_K"
    assert llmproxy_module._comfy_model_name({"prompt": {}}) == "comfyui"


def test_finished_render_is_recorded(llmproxy_module):
    mod = llmproxy_module
    mod._comfy_pending["p1"] = {"model": "comfyui:flux", "token_name": "comfy-client",
                                "client_ip": "1.2.3.4", "t_submit": time.time() - 40}
    history = {"p1": {
        "status": {"status_str": "success", "completed": True,
                   "messages": [["execution_start", {"timestamp": 1000}],
                                ["execution_success", {"timestamp": 23500}]]},
        "outputs": {"9": {"images": [{"filename": "a.png", "type": "output"},
                                     {"filename": "b.png", "type": "output"}]},
                    "10": {"images": [{"filename": "p.png", "type": "temp"}]}},
    }}
    _tick(mod, _comfy({"queue_running": [], "queue_pending": []}, history))
    assert "p1" not in mod._comfy_pending
    row = mod._db().execute(
        "SELECT model, token_name, status_code, gpu_seconds, images, videos FROM requests "
        "WHERE comfy_prompt_id='p1'").fetchone()
    assert row == ("comfyui:flux", "comfy-client", 200, 22.5, 2, 0)


def _record(mod, prompt_id, outputs):
    mod._comfy_record(prompt_id, {"model": "comfyui:wan", "token_name": "t", "client_ip": "",
                                  "t_submit": time.time()},
                      {"status": {"status_str": "success"}, "outputs": outputs})
    return mod._db().execute(
        f"SELECT images, videos FROM requests WHERE comfy_prompt_id='{prompt_id}'").fetchone()


def test_video_frames_are_not_counted_as_images(llmproxy_module):
    """Wan workflows save every frame as PNG next to the MP4 (VHS reports the
    MP4 under "gifs") -- that is one video, not 50 images."""
    frames = [{"filename": f"bild_{i:05}.png", "type": "output"} for i in range(49)]
    outputs = {"9": {"images": frames},
               "12": {"gifs": [{"filename": "clip_00001_.mp4", "type": "output", "format": "video/h264-mp4"}]}}
    assert _record(llmproxy_module, "v1", outputs) == (0, 1)


def test_core_animated_output_is_a_video(llmproxy_module):
    outputs = {"5": {"images": [{"filename": "a.webp", "type": "output"}], "animated": [True]}}
    assert _record(llmproxy_module, "v2", outputs) == (0, 1)


def test_render_still_queued_is_not_recorded(llmproxy_module):
    mod = llmproxy_module
    mod._comfy_pending["p2"] = {"model": "comfyui", "token_name": "t", "client_ip": "", "t_submit": time.time()}
    _tick(mod, _comfy({"queue_running": [[0, "p2", {}, {}, []]], "queue_pending": []}))
    assert "p2" in mod._comfy_pending


def test_lost_render_recorded_when_comfyui_down(llmproxy_module):
    """Erst nach COMFY_LOST_GRACE_S gilt ein Render als verloren: ein kurzer
    Aussetzer von ComfyUI (Video-VAE-Decode) ist kein Ausfall — siehe
    test_comfyui_render_outcome.py::test_brief_comfyui_outage_keeps_render_pending."""
    mod = llmproxy_module
    mod._comfy_pending["p3"] = {"model": "comfyui", "token_name": "t", "client_ip": "",
                                "t_submit": time.time() - mod.COMFY_LOST_GRACE_S - 60}
    _tick(mod, _comfy(None))
    assert "p3" not in mod._comfy_pending
    row = mod._db().execute("SELECT status_code FROM requests WHERE comfy_prompt_id='p3'").fetchone()
    assert row == (502,)


# ── GPU ownership: Ollama lock + idle unload ──────────────────────────────────

def test_running_comfyui_locks_ollama(llmproxy_module):
    mod = llmproxy_module
    _tick(mod, _comfy({"queue_running": [], "queue_pending": []}))
    assert mod._ollama_locked and mod._ollama_lock_auto


def test_idle_unload_stops_comfyui_and_unlocks(llmproxy_module, _state):
    mod = llmproxy_module
    mod._comfy_set_running(True)
    mod._ollama_locked, mod._ollama_lock_auto = True, True
    mod._comfy_last_activity = time.monotonic() - 601
    _tick(mod, _comfy({"queue_running": [], "queue_pending": []}))
    assert _state == ["/comfyui/stop"]
    assert not mod._comfy_running
    assert not mod._ollama_locked


def test_no_unload_while_busy(llmproxy_module, _state):
    mod = llmproxy_module
    mod._comfy_set_running(True)
    mod._comfy_last_activity = time.monotonic() - 601
    _tick(mod, _comfy({"queue_running": [[0, "x", {}, {}, []]], "queue_pending": []}))
    assert _state == []
    assert mod._comfy_running


def test_no_unload_when_disabled(llmproxy_module, _state):
    mod = llmproxy_module
    mod._comfyui_cfg["idle_unload_s"] = 0
    mod._comfy_set_running(True)
    mod._comfy_last_activity = time.monotonic() - 99999
    _tick(mod, _comfy({"queue_running": [], "queue_pending": []}))
    assert _state == []


def test_manual_lock_survives_comfyui_down(llmproxy_module):
    mod = llmproxy_module
    mod._ollama_locked, mod._ollama_lock_auto = True, False
    _tick(mod, _comfy(None))
    assert mod._ollama_locked


def test_auto_lock_released_when_comfyui_down(llmproxy_module):
    mod = llmproxy_module
    mod._ollama_locked, mod._ollama_lock_auto = True, True
    _tick(mod, _comfy(None))
    assert not mod._ollama_locked


def test_freshly_started_comfyui_not_unloaded_immediately(llmproxy_module, _state):
    """ComfyUI started locally on the GPU host while the proxy's idle clock
    is stale: idle time counts from when it came up, not from the last proxy
    request hours ago."""
    mod = llmproxy_module
    mod._comfy_last_activity = time.monotonic() - 99999
    _tick(mod, _comfy({"queue_running": [], "queue_pending": []}))
    assert _state == []
    assert mod._comfy_running


def test_ensure_running_starts_via_gpu_agent_and_locks(llmproxy_module, _state, monkeypatch):
    mod = llmproxy_module
    answers = iter([False, False, True])

    async def fake_ready():
        return next(answers)

    async def no_sleep(_):
        return None
    monkeypatch.setattr(mod, "_comfy_ready", fake_ready)
    monkeypatch.setattr(mod.asyncio, "sleep", no_sleep)
    asyncio.run(mod._comfy_ensure_running())
    assert _state == ["/comfyui/start"]
    assert mod._comfy_running
    assert mod._ollama_locked and mod._ollama_lock_auto


def test_ensure_running_respects_autostart_off(llmproxy_module, _state, monkeypatch):
    mod = llmproxy_module
    mod._comfyui_cfg["autostart"] = False

    async def not_ready():
        return False
    monkeypatch.setattr(mod, "_comfy_ready", not_ready)
    with pytest.raises(HTTPException) as exc:
        asyncio.run(mod._comfy_ensure_running())
    assert exc.value.status_code == 503
    assert _state == []
