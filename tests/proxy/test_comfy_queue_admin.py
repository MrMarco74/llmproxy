"""GET /admin/comfy/queue in proxy/llmproxy.py: Admin-Sicht für die Dashboard-Seite
"ComfyUI-Warteschlange". Nur Admin, liest nur (startet ComfyUI nie), fragt /queue
bei gestopptem ComfyUI gar nicht erst und hängt bei einem gpuhost-Ausfall nicht.

Fake-ComfyUI per httpx.MockTransport.
"""
import json
import time

import httpx
import pytest
from fastapi.testclient import TestClient


WORKFLOW = {"1": {"class_type": "CheckpointLoaderSimple", "inputs": {"ckpt_name": "sdxl/juggernaut_v9.safetensors"}},
            "2": {"class_type": "CLIPTextEncode", "inputs": {"text": "geheimer Prompt-Text"}}}


class FakeComfy:
    def __init__(self, up=True):
        self.up, self.calls = up, []
        self.running, self.pending = [], []

    def handler(self, req: httpx.Request) -> httpx.Response:
        self.calls.append((req.method, req.url.path))
        if not self.up:
            raise httpx.ConnectError("down", request=req)
        if req.url.path == "/queue":
            return httpx.Response(200, json={
                "queue_running": [[0, p, WORKFLOW, {"client_id": "x"}, []] for p in self.running],
                "queue_pending": [[i + 1, p, {}, {}, []] for i, p in enumerate(self.pending)]})
        return httpx.Response(404)


@pytest.fixture
def env(llmproxy_module, monkeypatch):
    mod = llmproxy_module
    mod._db_init()
    fake = FakeComfy()
    monkeypatch.setattr(mod, "_comfy_client",
                        httpx.AsyncClient(base_url="http://comfy.test",
                                          transport=httpx.MockTransport(fake.handler)))
    agent_calls = []

    async def fake_agent(path):
        agent_calls.append(path)
        return {"status": "ok"}
    monkeypatch.setattr(mod, "_gpu_agent_post", fake_agent)

    async def no_start():
        raise AssertionError("darf ComfyUI nicht starten")
    monkeypatch.setattr(mod, "_comfy_ensure_running", no_start)
    saved = mod._comfy_running
    yield mod, fake, agent_calls
    mod._comfy_set_running(saved)
    for t in ("comfy_jobs", "gpu_reservations"):
        mod._db().execute(f"DELETE FROM {t}")
    mod._db().commit()


def _job(mod, pid, token, status="queued", attempts=0, age=0.0, error=None):
    now = time.time() - age
    mod._db().execute(
        "INSERT INTO comfy_jobs (prompt_id, body, token_name, client_ip, status, attempts, misses, "
        "created_at, updated_at, error) VALUES (?, ?, ?, '1.2.3.4', ?, ?, 0, ?, ?, ?)",
        (pid, json.dumps({"prompt": WORKFLOW, "prompt_id": pid}), token, status, attempts, now, now, error))
    mod._db().commit()


def _admin(mod):
    return {"X-Admin-Token": mod._ADMIN_TOKEN}


def test_requires_admin(env):
    mod, fake, _ = env
    client = TestClient(mod.app)
    assert client.get("/admin/comfy/queue").status_code == 403
    assert client.get("/admin/comfy/queue", headers={"X-Admin-Token": "falsch"}).status_code == 403
    assert client.get("/admin/comfy/queue",
                      headers={"X-Chargeback-Token": mod._CHARGEBACK_TOKEN}).status_code == 403
    assert fake.calls == []


def test_shape_running_with_queue_jobs_and_reservations(env):
    mod, fake, agent_calls = env
    mod._comfy_set_running(True)
    _job(mod, "p-run", "client-a", attempts=1)
    _job(mod, "p-wait", "client-b")
    _job(mod, "p-done", "client-a", status="done", age=100)
    _job(mod, "p-fail", "client-b", status="failed", attempts=3, error="x" * 1000)
    fake.running, fake.pending = ["p-run"], ["p-wait", "p-ui"]
    now = time.time()
    mod._db().execute("INSERT INTO gpu_reservations (name, zweck, art, start_ts, end_ts, created_by) "
                      "VALUES ('godot', 'Test', 'frei', ?, ?, 'marco')", (now - 10, now + 600))
    mod._db().commit()

    r = TestClient(mod.app).get("/admin/comfy/queue", headers=_admin(mod))
    assert r.status_code == 200
    d = r.json()
    assert d["comfyui"]["state"] == "läuft" and d["comfyui"]["running"] is True
    run = d["queue"]["running"]
    assert [i["prompt_id"] for i in run] == ["p-run"]
    assert run[0]["token_name"] == "client-a" and run[0]["requeues"] == 1
    assert run[0]["hint"] == "juggernaut_v9"
    pend = {i["prompt_id"]: i for i in d["queue"]["pending"]}
    assert pend["p-wait"]["token_name"] == "client-b"
    assert pend["p-ui"]["token_name"] is None   # über die UI eingereicht, nicht erfasst
    assert {j["prompt_id"]: j["in_comfy"] for j in d["jobs"]["open"]} == {"p-run": "running",
                                                                         "p-wait": "pending"}
    fin = {j["prompt_id"]: j for j in d["jobs"]["finished"]}
    assert set(fin) == {"p-done", "p-fail"}
    assert fin["p-fail"]["requeues"] == 3 and len(fin["p-fail"]["error"]) == 300
    assert d["reservations"][0]["created_by"] == "marco"
    # Kein Prompt-Text, kein kompletter Body, keine Client-IP in der Antwort.
    assert "geheimer Prompt-Text" not in r.text and "1.2.3.4" not in r.text
    assert agent_calls == []


def test_stopped_comfyui_is_not_queried_and_not_started(env):
    mod, fake, agent_calls = env
    mod._comfy_set_running(False)
    _job(mod, "p-open", "client-a")
    r = TestClient(mod.app).get("/admin/comfy/queue", headers=_admin(mod))
    assert r.status_code == 200
    d = r.json()
    assert d["comfyui"]["state"] == "gestoppt"
    assert d["queue"] == {"running": [], "pending": []}
    assert [j["prompt_id"] for j in d["jobs"]["open"]] == ["p-open"]
    assert d["jobs"]["open"][0]["in_comfy"] is None
    assert fake.calls == [] and agent_calls == []


def test_unreachable_comfyui_reports_error_without_hanging(env):
    mod, fake, agent_calls = env
    mod._comfy_set_running(True)
    fake.up = False
    t0 = time.monotonic()
    r = TestClient(mod.app).get("/admin/comfy/queue", headers=_admin(mod))
    assert time.monotonic() - t0 < mod.COMFY_QUEUE_VIEW_TIMEOUT_S + 2
    d = r.json()
    assert r.status_code == 200 and d["comfyui"]["state"] == "nicht erreichbar"
    assert d["comfyui"]["error"] and d["queue"] == {"running": [], "pending": []}
    assert fake.calls == [("GET", "/queue")] and agent_calls == []
    # Die Ansicht selbst ändert den Laufzustand nicht (das macht nur der Tick).
    assert mod._comfy_running is True


def test_finished_limit(env):
    mod, _, _ = env
    for i in range(5):
        _job(mod, f"d{i}", "client-a", status="done", age=i)
    d = TestClient(mod.app).get("/admin/comfy/queue?finished_limit=2", headers=_admin(mod)).json()
    assert [j["prompt_id"] for j in d["jobs"]["finished"]] == ["d0", "d1"]
