"""Dauerhafte ComfyUI-Auftrags-Warteschlange (comfy_jobs) und GPU-Reservierung
in proxy/llmproxy.py: ein über den Proxy eingereichter Auftrag überlebt einen
ComfyUI-Neustart und wird mit derselben prompt_id neu eingereicht; eine
Reservierung "frei" hält ComfyUI und die lokalen LLMs von der GPU fern.

Fake-ComfyUI per httpx.MockTransport, der gpu-agent ist gestubbt.
"""
import asyncio
import json
import time

import httpx
import pytest
from fastapi import HTTPException
from starlette.requests import Request


class FakeComfy:
    def __init__(self, up=True):
        self.up, self.queue, self.history, self.posts = up, [], {}, []
        self.pending, self.deleted, self.interrupted = [], [], []
        self.post_status = 200

    def handler(self, req: httpx.Request) -> httpx.Response:
        if not self.up:
            raise httpx.ConnectError("down", request=req)
        if req.url.path in ("/queue", "/api/queue") and req.method == "POST":
            data = json.loads(req.content or b"{}")
            ids = list(self.pending) if data.get("clear") else data.get("delete", [])
            for pid in ids:
                if pid in self.pending:
                    self.pending.remove(pid)
                    self.deleted.append(pid)
            return httpx.Response(200)
        if req.url.path == "/interrupt" and req.method == "POST":
            self.interrupted.append(json.loads(req.content or b"{}").get("prompt_id"))
            return httpx.Response(200)
        if req.url.path == "/queue":
            return httpx.Response(200, json={"queue_running": [[0, p, {}] for p in self.queue],
                                             "queue_pending": [[1, p, {}] for p in self.pending]})
        if req.url.path.startswith("/history/"):
            pid = req.url.path.rsplit("/", 1)[-1]
            return httpx.Response(200, json={pid: self.history[pid]} if pid in self.history else {})
        if req.url.path == "/prompt" and req.method == "POST":
            body = json.loads(req.content)
            self.posts.append(body)
            if self.post_status != 200:
                return httpx.Response(self.post_status, json={"error": "invalid"})
            pid = body.get("prompt_id") or "generated-id"
            self.queue.append(pid)
            return httpx.Response(200, json={"prompt_id": pid, "number": 1})
        if req.url.path == "/system_stats":
            return httpx.Response(200, json={})
        return httpx.Response(404)

    def client(self, **kw) -> httpx.AsyncClient:
        return httpx.AsyncClient(transport=httpx.MockTransport(self.handler), **kw)


def _request(method="GET", headers=None, body: bytes = b"") -> Request:
    scope = {"type": "http", "method": method, "path": "/", "query_string": b"",
             "headers": [(k.lower().encode(), v.encode()) for k, v in (headers or {}).items()],
             "client": ("9.9.9.9", 12345)}

    async def receive():
        return {"type": "http.request", "body": body, "more_body": False}
    return Request(scope, receive)


def _tick(mod, fake):
    async def _run():
        async with fake.client() as c:
            await mod._comfy_tick(c)
    asyncio.run(_run())


def _job(mod, pid):
    row = mod._db().execute("SELECT status, attempts, misses FROM comfy_jobs WHERE prompt_id = ?",
                            (pid,)).fetchone()
    return dict(zip(("status", "attempts", "misses"), row)) if row else None


def _age(mod, pid, seconds=60):
    mod._db().execute("UPDATE comfy_jobs SET updated_at = ? WHERE prompt_id = ?", (time.time() - seconds, pid))
    mod._db().commit()


@pytest.fixture(autouse=True)
def _state(llmproxy_module, monkeypatch):
    mod = llmproxy_module
    mod._db_init()
    saved = (mod._ollama_locked, mod._ollama_lock_auto, mod._comfy_running, mod._comfy_busy,
             mod._comfy_last_activity, dict(mod._comfy_pending), mod._comfyui_cfg)
    mod._ollama_locked, mod._ollama_lock_auto = False, False
    mod._comfy_set_running(True)
    mod._comfy_pending.clear()
    mod._comfyui_cfg = {"autostart": True, "idle_unload_s": 600, "start_timeout_s": 5}
    mod._comfy_last_activity = time.monotonic()
    calls = []

    async def fake_agent(path):
        calls.append(path)
        return {"status": "ok", "killed": [1]}
    monkeypatch.setattr(mod, "_gpu_agent_post", fake_agent)

    async def fake_lock(locked, auto=False, reason=""):
        mod._ollama_locked, mod._ollama_lock_auto = locked, auto
    monkeypatch.setattr(mod, "_set_ollama_lock", fake_lock)

    async def no_notify(*a, **k):
        pass
    monkeypatch.setattr(mod, "_notify", no_notify)
    mod._token_map["tok-a"] = "client-a"
    mod._token_map["tok-b"] = "client-b"
    yield calls
    for t in ("comfy_jobs", "gpu_reservations"):
        mod._db().execute(f"DELETE FROM {t}")
    mod._db().execute("DELETE FROM requests WHERE comfy_prompt_id IS NOT NULL")
    mod._db().commit()
    mod._token_map.pop("tok-a", None)
    mod._token_map.pop("tok-b", None)
    (mod._ollama_locked, mod._ollama_lock_auto, running, mod._comfy_busy,
     mod._comfy_last_activity, pending, mod._comfyui_cfg) = saved
    mod._comfy_set_running(running)
    mod._comfy_pending.clear()
    mod._comfy_pending.update(pending)


def _submit(mod, fake, monkeypatch, body=None, headers=None):
    monkeypatch.setattr(mod, "_comfy_client", fake.client(base_url="http://comfy.test"))
    req = _request("POST", {"Authorization": "Bearer tok-a", **(headers or {})})
    resp = asyncio.run(mod._comfy_submit(req, body or {"prompt": {"1": {"class_type": "X"}}}))
    return json.loads(resp.body)["prompt_id"]


# ── Speichern beim Einreichen ──────────────────────────────────────────────────

def test_submit_sets_prompt_id_and_persists(llmproxy_module, monkeypatch):
    mod, fake = llmproxy_module, FakeComfy()
    pid = _submit(mod, fake, monkeypatch)
    assert fake.posts[0]["prompt_id"] == pid != "generated-id"
    assert _job(mod, pid) == {"status": "queued", "attempts": 0, "misses": 0}
    stored = json.loads(mod._db().execute("SELECT body FROM comfy_jobs").fetchone()[0])
    assert stored["prompt_id"] == pid and stored["prompt"] == {"1": {"class_type": "X"}}


def test_submit_keeps_client_prompt_id(llmproxy_module, monkeypatch):
    mod, fake = llmproxy_module, FakeComfy()
    pid = _submit(mod, fake, monkeypatch, {"prompt": {}, "prompt_id": "11111111-2222-3333-4444-555555555555"})
    assert pid == "11111111-2222-3333-4444-555555555555"


# ── Abgleich / Neueinreichung ─────────────────────────────────────────────────

def test_lost_after_restart_requeued_with_same_id(llmproxy_module, monkeypatch):
    mod, fake = llmproxy_module, FakeComfy()
    pid = _submit(mod, fake, monkeypatch)
    fake.queue.clear()                 # ComfyUI neu gestartet: Warteschlange weg
    mod._comfy_set_running(False)      # Tick sah es zwischendurch als gestoppt
    _tick(mod, fake)
    assert [p["prompt_id"] for p in fake.posts] == [pid, pid]
    assert _job(mod, pid)["attempts"] == 1
    assert pid in mod._comfy_pending


def test_single_miss_is_tolerated(llmproxy_module, monkeypatch):
    mod, fake = llmproxy_module, FakeComfy()
    pid = _submit(mod, fake, monkeypatch)
    _age(mod, pid)
    fake.queue.clear()
    _tick(mod, fake)                   # einmal weder Queue noch History: noch kein Verlust
    assert len(fake.posts) == 1 and _job(mod, pid)["misses"] == 1
    _age(mod, pid)
    _tick(mod, fake)
    assert len(fake.posts) == 2 and _job(mod, pid)["attempts"] == 1


def test_young_job_not_counted(llmproxy_module, monkeypatch):
    mod, fake = llmproxy_module, FakeComfy()
    pid = _submit(mod, fake, monkeypatch)
    fake.queue.clear()
    _tick(mod, fake)
    _tick(mod, fake)
    assert len(fake.posts) == 1 and _job(mod, pid)["misses"] == 0


def test_in_queue_resets_misses(llmproxy_module, monkeypatch):
    mod, fake = llmproxy_module, FakeComfy()
    pid = _submit(mod, fake, monkeypatch)
    mod._comfy_job_update(pid, misses=1)
    _tick(mod, fake)
    assert _job(mod, pid)["misses"] == 0 and len(fake.posts) == 1


def test_history_marks_done_and_error(llmproxy_module, monkeypatch):
    mod, fake = llmproxy_module, FakeComfy()
    ok = _submit(mod, fake, monkeypatch)
    bad = _submit(mod, fake, monkeypatch)
    fake.queue.clear()
    fake.history = {ok: {"status": {"status_str": "success"}, "outputs": {}},
                    bad: {"status": {"status_str": "error", "messages": []}, "outputs": {}}}
    mod._comfy_set_running(False)
    _tick(mod, fake)
    assert _job(mod, ok)["status"] == "done" and _job(mod, bad)["status"] == "error"
    assert len(fake.posts) == 2


def test_gives_up_after_max(llmproxy_module, monkeypatch):
    mod, fake = llmproxy_module, FakeComfy()
    pid = _submit(mod, fake, monkeypatch)
    for _ in range(4):
        fake.queue.clear()
        mod._comfy_set_running(False)
        _tick(mod, fake)
    assert len(fake.posts) == 1 + 3
    assert _job(mod, pid)["status"] == "failed"


def test_rejected_resubmit_fails_job(llmproxy_module, monkeypatch):
    mod, fake = llmproxy_module, FakeComfy()
    pid = _submit(mod, fake, monkeypatch)
    fake.queue.clear()
    fake.post_status = 400
    mod._comfy_set_running(False)
    _tick(mod, fake)
    assert _job(mod, pid)["status"] == "failed"


def test_history_unreachable_is_not_loss(llmproxy_module, monkeypatch):
    mod, fake = llmproxy_module, FakeComfy()
    pid = _submit(mod, fake, monkeypatch)
    fake.queue.clear()
    orig = fake.handler

    def broken(req):
        if req.url.path.startswith("/history/"):
            return httpx.Response(500)
        return orig(req)
    fake.handler = broken
    mod._comfy_set_running(False)
    _tick(mod, fake)
    assert len(fake.posts) == 1 and _job(mod, pid)["status"] == "queued"


def test_no_requeue_while_comfy_down(llmproxy_module, monkeypatch):
    mod, fake = llmproxy_module, FakeComfy()
    pid = _submit(mod, fake, monkeypatch)
    fake.up = False
    _tick(mod, fake)
    assert len(fake.posts) == 1 and _job(mod, pid)["attempts"] == 0


def test_ensure_running_requeues_before_ready(llmproxy_module, monkeypatch):
    mod, fake = llmproxy_module, FakeComfy()
    pid = _submit(mod, fake, monkeypatch)
    fake.queue.clear()
    mod._comfy_set_running(False)
    monkeypatch.setattr(mod, "_comfy_ready", _ready_after_start(mod))
    monkeypatch.setattr(mod.asyncio, "sleep", _nosleep)
    asyncio.run(mod._comfy_ensure_running())
    assert [p["prompt_id"] for p in fake.posts] == [pid, pid]


def _ready_after_start(mod):
    state = {"n": 0}

    async def ready():
        state["n"] += 1
        return state["n"] > 1        # erster Check: aus, nach dem Start: bereit
    return ready


async def _nosleep(*_a, **_k):
    return None


def test_idle_unload_waits_for_open_jobs(llmproxy_module, monkeypatch, _state):
    mod, fake = llmproxy_module, FakeComfy()
    pid = _submit(mod, fake, monkeypatch)
    mod._comfy_pending.clear()
    _age(mod, pid)
    fake.queue.clear()
    mod._comfy_last_activity = time.monotonic() - 10_000
    _tick(mod, fake)                    # erster Fehlbefund: Auftrag noch offen
    assert "/comfyui/stop" not in _state
    mod._comfy_job_update(pid, status="done")
    mod._comfy_last_activity = time.monotonic() - 10_000
    _tick(mod, fake)
    assert "/comfyui/stop" in _state


# ── GPU-Reservierung ───────────────────────────────────────────────────────────

def _reserve(mod, art="frei", dauer=30, token="tok-a", name="godot-tests"):
    body = json.dumps({"name": name, "zweck": "Test", "dauer_min": dauer, "art": art}).encode()
    return asyncio.run(mod.create_gpu_reservation(_request("POST", {"Authorization": f"Bearer {token}"}, body)))


def test_reservation_frei_blocks_start(llmproxy_module, _state):
    mod = llmproxy_module
    _reserve(mod)
    mod._comfy_set_running(False)
    with pytest.raises(HTTPException) as e:
        asyncio.run(mod._comfy_ensure_running())
    assert e.value.status_code == 503 and e.value.detail["gpu_reserved"]
    assert "/comfyui/start" not in _state


def test_reservation_frei_unloads_when_idle_and_locks(llmproxy_module, _state):
    mod, fake = llmproxy_module, FakeComfy()
    _reserve(mod)
    fake.queue = ["busy-job"]
    _tick(mod, fake)
    assert "/comfyui/stop" not in _state          # Auftrag läuft: erst fertig werden lassen
    fake.queue = []
    _tick(mod, fake)
    assert "/comfyui/stop" in _state
    assert mod._ollama_locked and mod._ollama_lock_auto


def test_reservation_frei_lock_released_after_end(llmproxy_module):
    mod, fake = llmproxy_module, FakeComfy(up=False)
    res = _reserve(mod)
    _tick(mod, fake)
    assert mod._ollama_locked
    asyncio.run(mod.release_gpu_reservation(_request("DELETE", {"Authorization": "Bearer tok-a"}), res["id"]))
    _tick(mod, fake)
    assert not mod._ollama_locked


def test_reservation_frei_defers_requeue(llmproxy_module, monkeypatch):
    mod, fake = llmproxy_module, FakeComfy()
    pid = _submit(mod, fake, monkeypatch)
    _reserve(mod)
    fake.queue.clear()
    mod._comfy_set_running(False)
    _tick(mod, fake)
    assert len(fake.posts) == 1 and _job(mod, pid)["status"] == "queued"


def test_reservation_comfyui_prevents_idle_unload(llmproxy_module, _state):
    mod, fake = llmproxy_module, FakeComfy()
    _reserve(mod, art="comfyui")
    mod._comfy_last_activity = time.monotonic() - 10_000
    _tick(mod, fake)
    assert "/comfyui/stop" not in _state


def test_reservation_expires(llmproxy_module):
    mod = llmproxy_module
    res = _reserve(mod)
    mod._db().execute("UPDATE gpu_reservations SET end_ts = ? WHERE id = ?", (time.time() - 1, res["id"]))
    mod._db().commit()
    assert mod._gpu_reservation_active("frei") is None


@pytest.mark.parametrize("body", [
    {"zweck": "x", "dauer_min": 10},                              # name fehlt
    {"name": "a", "dauer_min": 10, "art": "alles"},               # art unbekannt
    {"name": "a", "dauer_min": 0},                                # Dauer 0
    {"name": "a", "dauer_min": 24 * 60 + 1},                      # länger als 24 h
])
def test_reservation_validation(llmproxy_module, body):
    req = _request("POST", {"Authorization": "Bearer tok-a"}, json.dumps(body).encode())
    with pytest.raises(HTTPException) as e:
        asyncio.run(llmproxy_module.create_gpu_reservation(req))
    assert e.value.status_code == 400


def test_reservation_requires_token(llmproxy_module):
    req = _request("POST", {}, json.dumps({"name": "a", "dauer_min": 5}).encode())
    with pytest.raises(HTTPException) as e:
        asyncio.run(llmproxy_module.create_gpu_reservation(req))
    assert e.value.status_code == 401


def test_reservation_list_and_release(llmproxy_module):
    mod = llmproxy_module
    res = _reserve(mod)
    listed = asyncio.run(mod.list_gpu_reservations())["reservations"]
    assert [r["id"] for r in listed] == [res["id"]] and listed[0]["name"] == "godot-tests"
    asyncio.run(mod.release_gpu_reservation(_request("DELETE", {"Authorization": "Bearer tok-a"}), res["id"]))
    assert asyncio.run(mod.list_gpu_reservations())["reservations"] == []
    with pytest.raises(HTTPException) as e:
        asyncio.run(mod.release_gpu_reservation(_request("DELETE", {"Authorization": "Bearer tok-a"}), res["id"]))
    assert e.value.status_code == 404


# ── Stand abfragen ─────────────────────────────────────────────────────────────

def test_job_status_endpoint_only_own_jobs(llmproxy_module, monkeypatch):
    mod, fake = llmproxy_module, FakeComfy()
    pid = _submit(mod, fake, monkeypatch)
    own = asyncio.run(mod.get_comfy_job(_request(headers={"Authorization": "Bearer tok-a"}), pid))
    assert own["status"] == "queued" and own["attempts"] == 0
    with pytest.raises(HTTPException) as e:
        asyncio.run(mod.get_comfy_job(_request(headers={"Authorization": "Bearer tok-b"}), pid))
    assert e.value.status_code == 404
    lst = asyncio.run(mod.list_comfy_jobs(_request(headers={"Authorization": "Bearer tok-a"}), status="queued"))
    assert [j["prompt_id"] for j in lst["jobs"]] == [pid]
    other = asyncio.run(mod.list_comfy_jobs(_request(headers={"Authorization": "Bearer tok-b"})))
    assert other["jobs"] == []


# ── Review-Fixes ───────────────────────────────────────────────────────────────

def test_concurrent_requeue_submits_once(llmproxy_module, monkeypatch):
    """Tick und Kaltstart gleichzeitig: der Lock verhindert die Doppel-Einreichung."""
    mod, fake = llmproxy_module, FakeComfy()
    pid = _submit(mod, fake, monkeypatch)
    fake.queue.clear()

    async def slow(req):
        await asyncio.sleep(0.01)      # echte Verschränkung der beiden Abgleiche
        return fake.handler(req)

    async def _run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(slow)) as c:
            await asyncio.gather(mod._comfy_requeue(c, fresh=True), mod._comfy_requeue(c, fresh=True))
    asyncio.run(_run())
    assert [p["prompt_id"] for p in fake.posts] == [pid, pid]
    assert _job(mod, pid)["attempts"] == 1


def test_ensure_running_uses_real_queue(llmproxy_module, monkeypatch):
    """Kaltstart-Abgleich mit echter /queue: steht der Auftrag noch drin, nicht neu einreichen."""
    mod, fake = llmproxy_module, FakeComfy()
    pid = _submit(mod, fake, monkeypatch)          # bleibt in fake.queue
    mod._comfy_set_running(False)
    monkeypatch.setattr(mod, "_comfy_ready", _ready_after_start(mod))
    monkeypatch.setattr(mod.asyncio, "sleep", _nosleep)
    asyncio.run(mod._comfy_ensure_running())
    assert len(fake.posts) == 1 and _job(mod, pid)["attempts"] == 0


def test_job_saved_after_snapshot_not_requeued(llmproxy_module, monkeypatch):
    """Ein Auftrag, der erst nach der /queue-Momentaufnahme gespeichert wird, fehlt
    dort zwangsläufig - er darf auch bei fresh nicht neu eingereicht werden."""
    mod, fake = llmproxy_module, FakeComfy()
    _submit(mod, fake, monkeypatch)     # ein offener Auftrag, der in der Queue steht
    orig = fake.handler

    def handler(req):
        resp = orig(req)
        if req.url.path == "/queue":
            mod._comfy_job_save("late-job", {"prompt": {}, "prompt_id": "late-job"}, "client-a", "1.2.3.4")
        return resp
    fake.handler = handler

    async def _run():
        async with fake.client() as c:
            await mod._comfy_requeue(c, fresh=True)
    asyncio.run(_run())
    assert len(fake.posts) == 1 and _job(mod, "late-job")["attempts"] == 0


def test_frei_still_marks_finished_jobs_done(llmproxy_module, monkeypatch):
    mod, fake = llmproxy_module, FakeComfy()
    pid = _submit(mod, fake, monkeypatch)
    _reserve(mod)
    fake.queue.clear()
    fake.history = {pid: {"status": {"status_str": "success"}, "outputs": {}}}
    _tick(mod, fake)
    assert _job(mod, pid)["status"] == "done" and len(fake.posts) == 1


def test_reconcile_before_stop_marks_done_without_resubmit(llmproxy_module, monkeypatch):
    mod, fake = llmproxy_module, FakeComfy()
    done = _submit(mod, fake, monkeypatch)
    lost = _submit(mod, fake, monkeypatch)
    fake.queue.clear()
    fake.history = {done: {"status": {"status_str": "success"}, "outputs": {}}}
    mod._comfy_job_update(lost, misses=1)   # zweites Fehlen in Folge: wäre sonst fällig
    _age(mod, lost)

    async def _run():
        async with fake.client() as c:
            await mod._comfy_reconcile_before_stop(c)
    asyncio.run(_run())
    assert _job(mod, done)["status"] == "done"
    assert _job(mod, lost)["status"] == "queued" and len(fake.posts) == 2


def test_resubmit_5xx_retries_without_counting(llmproxy_module, monkeypatch):
    mod, fake = llmproxy_module, FakeComfy()
    pid = _submit(mod, fake, monkeypatch)
    fake.queue.clear()
    fake.post_status = 503
    mod._comfy_set_running(False)
    _tick(mod, fake)
    assert _job(mod, pid) == {"status": "queued", "attempts": 0, "misses": 0}
    fake.post_status = 200
    mod._comfy_set_running(False)
    _tick(mod, fake)
    assert _job(mod, pid)["attempts"] == 1


def test_foreign_prompt_id_rejected(llmproxy_module, monkeypatch):
    mod, fake = llmproxy_module, FakeComfy()
    pid = _submit(mod, fake, monkeypatch)
    monkeypatch.setattr(mod, "_comfy_client", fake.client(base_url="http://comfy.test"))
    req = _request("POST", {"Authorization": "Bearer tok-b"})
    with pytest.raises(HTTPException) as e:
        asyncio.run(mod._comfy_submit(req, {"prompt": {"evil": 1}, "prompt_id": pid}))
    assert e.value.status_code == 409 and len(fake.posts) == 1
    stored = json.loads(mod._db().execute("SELECT body FROM comfy_jobs WHERE prompt_id = ?", (pid,)).fetchone()[0])
    assert "evil" not in stored["prompt"]
    with pytest.raises(ValueError):
        mod._comfy_job_save(pid, {"prompt": {}}, "client-b", None)


def test_same_token_may_reuse_prompt_id(llmproxy_module, monkeypatch):
    mod, fake = llmproxy_module, FakeComfy()
    pid = _submit(mod, fake, monkeypatch)
    mod._comfy_job_update(pid, status="done")
    assert _submit(mod, fake, monkeypatch, {"prompt": {}, "prompt_id": pid}) == pid
    assert _job(mod, pid)["status"] == "queued"


def test_reservation_release_only_creator_or_admin(llmproxy_module, monkeypatch):
    mod = llmproxy_module
    res = _reserve(mod, token="tok-a")
    with pytest.raises(HTTPException) as e:
        asyncio.run(mod.release_gpu_reservation(_request("DELETE", {"Authorization": "Bearer tok-b"}), res["id"]))
    assert e.value.status_code == 403
    assert mod._gpu_reservation_active("frei")
    monkeypatch.setattr(mod, "_ADMIN_TOKEN", "admin-test-token")
    asyncio.run(mod.release_gpu_reservation(_request("DELETE", {"X-Admin-Token": "admin-test-token"}), res["id"]))
    assert mod._gpu_reservation_active("frei") is None


def test_reservation_public_list_hides_creator(llmproxy_module):
    mod = llmproxy_module
    _reserve(mod)
    listed = asyncio.run(mod.list_gpu_reservations())["reservations"]
    assert listed and "created_by" not in listed[0]


@pytest.mark.parametrize("art,dauer,ok", [
    ("frei", 240, True), ("frei", 241, False), ("comfyui", 241, True), ("comfyui", 1441, False),
    ("frei", 0.5, False), ("frei", 1, True),
])
def test_reservation_duration_limits(llmproxy_module, art, dauer, ok):
    mod = llmproxy_module
    if ok:
        assert _reserve(mod, art=art, dauer=dauer)["art"] == art
    else:
        with pytest.raises(HTTPException) as e:
            _reserve(mod, art=art, dauer=dauer)
        assert e.value.status_code == 400


# ── Abbrechen und Herkunft ─────────────────────────────────────────────────────

def _wait(fake, pid):
    """Auftrag in ComfyUI von 'läuft' nach 'wartet' verschieben."""
    fake.queue.remove(pid)
    fake.pending.append(pid)


def test_cancel_pending_job_deletes_and_is_not_requeued(llmproxy_module, monkeypatch):
    mod, fake = llmproxy_module, FakeComfy()
    pid = _submit(mod, fake, monkeypatch)
    _wait(fake, pid)
    out = asyncio.run(mod.cancel_comfy_job(_request("DELETE", {"Authorization": "Bearer tok-a"}), pid))
    assert out["cancelled"] and out["comfy"] == "aus der Queue gelöscht"
    assert fake.deleted == [pid] and _job(mod, pid)["status"] == "cancelled"
    assert pid not in mod._comfy_pending
    _age(mod, pid)
    _tick(mod, fake)
    _age(mod, pid)
    _tick(mod, fake)
    assert len(fake.posts) == 1          # nicht wiederbelebt


def test_cancel_running_job_interrupts(llmproxy_module, monkeypatch):
    mod, fake = llmproxy_module, FakeComfy()
    pid = _submit(mod, fake, monkeypatch)
    out = asyncio.run(mod.cancel_comfy_job(_request("DELETE", {"Authorization": "Bearer tok-a"}), pid))
    assert out["comfy"] == "unterbrochen" and fake.interrupted == [pid]


def test_cancel_foreign_job_404_and_finished_noop(llmproxy_module, monkeypatch):
    mod, fake = llmproxy_module, FakeComfy()
    pid = _submit(mod, fake, monkeypatch)
    with pytest.raises(HTTPException) as e:
        asyncio.run(mod.cancel_comfy_job(_request("DELETE", {"Authorization": "Bearer tok-b"}), pid))
    assert e.value.status_code == 404 and _job(mod, pid)["status"] == "queued"
    mod._comfy_job_update(pid, status="done")
    out = asyncio.run(mod.cancel_comfy_job(_request("DELETE", {"Authorization": "Bearer tok-a"}), pid))
    assert out == {"prompt_id": pid, "status": "done", "cancelled": False, "comfy": None}


def test_queue_delete_via_passthrough_marks_cancelled(llmproxy_module, monkeypatch):
    """ComfyUI-Oberfläche/Client löscht per POST /queue: der Abgleich darf den Auftrag
    danach nicht als verloren neu einreichen (Fehler vom 2026-11-30)."""
    mod, fake = llmproxy_module, FakeComfy()
    gone = _submit(mod, fake, monkeypatch)
    stays = _submit(mod, fake, monkeypatch)
    _wait(fake, gone)
    body = json.dumps({"delete": [gone, stays]}).encode()   # stays läuft: ComfyUI ignoriert ihn
    req = _request("POST", {"Authorization": "Bearer tok-b", "Content-Type": "application/json"}, body)
    resp = asyncio.run(mod.comfy_passthrough(req, "queue"))
    assert resp.status_code == 200 and fake.deleted == [gone]
    assert _job(mod, gone)["status"] == "cancelled" and _job(mod, stays)["status"] == "queued"
    _age(mod, gone)
    _tick(mod, fake)
    _age(mod, gone)
    _tick(mod, fake)
    assert [p["prompt_id"] for p in fake.posts] == [gone, stays]


def test_queue_clear_via_passthrough_marks_pending_cancelled(llmproxy_module, monkeypatch):
    mod, fake = llmproxy_module, FakeComfy()
    a, b = _submit(mod, fake, monkeypatch), _submit(mod, fake, monkeypatch)
    _wait(fake, a)
    req = _request("POST", {"Authorization": "Bearer tok-a"}, b'{"clear": true}')
    asyncio.run(mod.comfy_passthrough(req, "api/queue"))
    assert _job(mod, a)["status"] == "cancelled" and _job(mod, b)["status"] == "queued"


def test_source_header_stored_and_sanitised(llmproxy_module, monkeypatch):
    mod, fake = llmproxy_module, FakeComfy()
    pid = _submit(mod, fake, monkeypatch, headers={"X-Llmproxy-Source": "  stresserbse 2026-11-29\x07" + "x" * 200})
    src = mod._db().execute("SELECT source FROM comfy_jobs WHERE prompt_id = ?", (pid,)).fetchone()[0]
    assert src.startswith("stresserbse 2026-11-29") and len(src) == 80 and "\x07" not in src
    own = asyncio.run(mod.get_comfy_job(_request(headers={"Authorization": "Bearer tok-a"}), pid))
    assert own["source"] == src
    plain = _submit(mod, fake, monkeypatch)
    assert mod._db().execute("SELECT source FROM comfy_jobs WHERE prompt_id = ?", (plain,)).fetchone()[0] is None


def test_patch_source_owner_only(llmproxy_module, monkeypatch):
    mod, fake = llmproxy_module, FakeComfy()
    pid = _submit(mod, fake, monkeypatch)

    def patch(tok, body):
        req = _request("PATCH", {"Authorization": f"Bearer {tok}"}, body)
        return asyncio.run(mod.set_comfy_job_source(req, pid))
    with pytest.raises(HTTPException) as e:
        patch("tok-b", b'{"source": "fremd"}')
    assert e.value.status_code == 404
    assert mod._db().execute("SELECT source FROM comfy_jobs WHERE prompt_id = ?", (pid,)).fetchone()[0] is None
    with pytest.raises(HTTPException) as e:
        patch("tok-a", b'{"falsch": 1}')
    assert e.value.status_code == 400
    assert patch("tok-a", b'{"source": " stresserbse 2026-11-29\\u0007 "}')["source"] == "stresserbse 2026-11-29"
    assert mod._db().execute("SELECT status FROM comfy_jobs WHERE prompt_id = ?", (pid,)).fetchone()[0] == "queued"
