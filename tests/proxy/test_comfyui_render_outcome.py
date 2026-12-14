"""Wie ein ComfyUI-Render abgerechnet wird, wenn er *nicht* erfolgreich war.

Produktionsbefund: am 11.09. leerte der Nutzer die Queue (POST /queue) und
interrupted den laufenden Render. Der Proxy schrieb daraufhin 10 Renders als
502/500 in `requests` -- ein bewusster Abbruch war damit von einem echten
Ausfall nicht zu unterscheiden und verfaelschte die Fehlerstatistik. Ausserdem
ging die ComfyUI-Fehlermeldung bei `execution_error` komplett verloren.

Statuscodes hier: 200 = fertig, 499 = abgebrochen (Client/Nutzer, wie nginx),
500 = ComfyUI-Fehler, 502 = Render verloren (ComfyUI weg, kein History-Eintrag).
"""
import time

import httpx
import pytest


def _comfy(queue: dict | None, history: dict | None = None) -> httpx.AsyncClient:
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


EMPTY_QUEUE = {"queue_running": [], "queue_pending": []}


@pytest.fixture
def comfy_env(llmproxy_module, monkeypatch):
    mod = llmproxy_module
    saved = (mod._ollama_locked, mod._ollama_lock_auto, mod._comfy_running,
             dict(mod._comfy_pending), mod._comfyui_cfg)
    mod._ollama_locked, mod._ollama_lock_auto = False, False
    mod._comfy_set_running(True)
    mod._comfy_pending.clear()
    mod._comfyui_cfg = {"autostart": True, "idle_unload_s": 0, "start_timeout_s": 5}

    async def fake_agent(path):
        return {"status": "stopped"}
    monkeypatch.setattr(mod, "_gpu_agent_post", fake_agent)
    yield mod
    mod._db().execute("DELETE FROM requests WHERE comfy_prompt_id IS NOT NULL")
    mod._db().execute("DELETE FROM failures WHERE endpoint='/prompt'")
    mod._db().commit()
    (mod._ollama_locked, mod._ollama_lock_auto, running, pending, mod._comfyui_cfg) = saved
    mod._comfy_set_running(running)
    mod._comfy_pending.clear()
    mod._comfy_pending.update(pending)


def _ctx(submitted_s_ago: float = 0.0):
    return {"model": "comfyui:Wan2.2", "token_name": "t", "client_ip": "1.2.3.4",
            "t_submit": time.time() - submitted_s_ago}


def _row(mod, prompt_id, *cols):
    return mod._db().execute(
        f"SELECT {', '.join(cols)} FROM requests WHERE comfy_prompt_id=?", [prompt_id]).fetchone()


def _failures(mod, prompt_id):
    return mod._db().execute(
        "SELECT failure_reason, status_code, last_user_message FROM failures "
        "WHERE endpoint='/prompt' AND last_user_message LIKE ?", [f"%{prompt_id}%"]).fetchall()


def test_interrupted_render_is_recorded_as_cancelled(comfy_env):
    mod = comfy_env
    entry = {"status": {"status_str": "error", "messages": [
        ["execution_start", {"timestamp": 1_000_000}],
        ["execution_interrupted", {"timestamp": 1_012_000}]]}, "outputs": {}}

    mod._comfy_record("c1", _ctx(), entry)

    assert _row(mod, "c1", "status_code")[0] == 499


def test_cancelled_render_keeps_its_gpu_seconds(comfy_env):
    """Die GPU-Zeit bis zum Abbruch ist verbraucht und muss abgerechnet werden -
    in Produktion waren 9 von 10 abgebrochenen Renders ohne gpu_seconds."""
    mod = comfy_env
    entry = {"status": {"status_str": "error", "messages": [
        ["execution_start", {"timestamp": 1_000_000}],
        ["execution_interrupted", {"timestamp": 1_012_000}]]}, "outputs": {}}

    mod._comfy_record("c2", _ctx(), entry)

    assert _row(mod, "c2", "gpu_seconds")[0] == pytest.approx(12.0)


def test_cancelled_render_is_not_counted_as_failure(comfy_env):
    mod = comfy_env
    entry = {"status": {"status_str": "error", "messages": [
        ["execution_start", {"timestamp": 1_000_000}],
        ["execution_interrupted", {"timestamp": 1_001_000}]]}, "outputs": {}}

    mod._comfy_record("c3", _ctx(), entry)

    assert _failures(mod, "c3") == []


def test_execution_error_is_recorded_with_comfyui_message(comfy_env):
    mod = comfy_env
    entry = {"status": {"status_str": "error", "messages": [
        ["execution_start", {"timestamp": 1_000_000}],
        ["execution_error", {"timestamp": 1_002_000,
                             "exception_message": "Allocation on device: out of memory",
                             "node_type": "KSampler"}]]}, "outputs": {}}

    mod._comfy_record("c4", _ctx(), entry)

    assert _row(mod, "c4", "status_code")[0] == 500
    reasons = _failures(mod, "c4")
    assert reasons, "ComfyUI-Fehler muss in failures landen"
    assert reasons[0][0] == "comfy_error"
    assert "out of memory" in reasons[0][2]


def test_successful_render_stays_200(comfy_env):
    mod = comfy_env
    entry = {"status": {"status_str": "success", "messages": [
        ["execution_start", {"timestamp": 1_000_000}],
        ["execution_success", {"timestamp": 1_005_000}]]},
        "outputs": {"9": {"images": [{"filename": "a.png", "type": "output"}]}}}

    mod._comfy_record("c5", _ctx(), entry)

    assert _row(mod, "c5", "status_code", "images")[0:2] == (200, 1)


def test_lost_render_is_recorded_as_failure(comfy_env):
    mod = comfy_env

    mod._comfy_record("c6", _ctx(), None)

    assert _row(mod, "c6", "status_code")[0] == 502
    assert _failures(mod, "c6")[0][0] == "comfy_lost"


# ── Wann gilt ein Render als verloren? ───────────────────────────────────────

async def test_brief_comfyui_outage_keeps_render_pending(comfy_env):
    """Ein einzelner fehlgeschlagener /queue-Poll darf laufende Renders nicht
    fuer verloren erklaeren -- ComfyUI antwortet beim VAE-Decode eines Videos
    durchaus mal minutenlang nicht."""
    mod = comfy_env
    mod._comfy_pending["c7"] = _ctx()

    async with _comfy(None) as client:
        await mod._comfy_tick(client)

    assert "c7" in mod._comfy_pending
    assert _row(mod, "c7", "status_code") is None


async def test_prolonged_comfyui_outage_records_render_as_lost(comfy_env):
    mod = comfy_env
    mod._comfy_pending["c8"] = _ctx(submitted_s_ago=mod.COMFY_LOST_GRACE_S + 60)

    async with _comfy(None) as client:
        await mod._comfy_tick(client)

    assert "c8" not in mod._comfy_pending
    assert _row(mod, "c8", "status_code")[0] == 502


async def test_render_gone_from_queue_and_history_is_lost_after_grace(comfy_env):
    """ComfyUI laeuft, der Prompt ist aber weder in der Queue noch in der
    History -- z.B. weil die Queue geleert wurde, bevor er startete."""
    mod = comfy_env
    mod._comfy_pending["c9"] = _ctx(submitted_s_ago=60)

    async with _comfy(EMPTY_QUEUE, history={}) as client:
        await mod._comfy_tick(client)

    assert "c9" not in mod._comfy_pending
    assert _row(mod, "c9", "status_code")[0] == 502
