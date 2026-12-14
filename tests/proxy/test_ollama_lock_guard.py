"""Exercises the real _guard_ollama_lock FastAPI dependency in
proxy/llmproxy.py.

The lock exists to free the GPU for ComfyUI, so it must block local models
but let a frontier model through — that request never touches the GPU.
Before this, a frontier request on /api/chat hit the same hard 503, which
locked out clients whose model runs in the cloud.
"""
import asyncio
import json

import pytest
from fastapi import HTTPException
from starlette.requests import Request


def _fake_request(model: str | None, path: str = "/api/chat") -> Request:
    """A Request whose body is a JSON payload naming `model`. Pass None for a
    body that isn't valid JSON at all."""
    body = json.dumps({"model": model}).encode() if model is not None else b"not json"

    async def receive():
        return {"type": "http.request", "body": body, "more_body": False}

    scope = {
        "type": "http", "method": "POST", "path": path,
        "headers": [(b"content-type", b"application/json")],
        "client": ("9.9.9.9", 12345),
    }
    return Request(scope, receive=receive)


@pytest.fixture(autouse=True)
def _restore_lock(llmproxy_module):
    original = llmproxy_module._ollama_locked
    yield
    llmproxy_module._ollama_locked = original


def test_noop_when_unlocked(llmproxy_module):
    llmproxy_module._ollama_locked = False
    asyncio.run(llmproxy_module._guard_ollama_lock(_fake_request("qwen3:14b")))


def test_blocks_local_model_when_locked(llmproxy_module):
    llmproxy_module._ollama_locked = True
    with pytest.raises(HTTPException) as exc:
        asyncio.run(llmproxy_module._guard_ollama_lock(_fake_request("qwen3:14b")))
    assert exc.value.status_code == 503
    assert exc.value.detail["ollama_locked"] is True
    assert exc.value.headers["Retry-After"] == "60"


def test_allows_frontier_model_when_locked(llmproxy_module, frontier_model):
    llmproxy_module._ollama_locked = True
    asyncio.run(llmproxy_module._guard_ollama_lock(_fake_request(frontier_model)))


def test_blocks_unparseable_body_when_locked(llmproxy_module):
    """No readable model name means no evidence it's a frontier request —
    stay blocked rather than opening the lock on a malformed payload."""
    llmproxy_module._ollama_locked = True
    with pytest.raises(HTTPException) as exc:
        asyncio.run(llmproxy_module._guard_ollama_lock(_fake_request(None)))
    assert exc.value.status_code == 503


def test_body_still_readable_by_handler_after_guard(llmproxy_module, frontier_model):
    """The guard consumes the body; Starlette caches it so the route handler
    can still await request.json(). If that ever stops holding, every native
    endpoint breaks under an active lock."""
    llmproxy_module._ollama_locked = True
    request = _fake_request(frontier_model)

    async def _run():
        await llmproxy_module._guard_ollama_lock(request)
        return await request.json()

    assert asyncio.run(_run())["model"] == frontier_model


# ── Sichtbarkeit: abgewiesene Anfragen müssen im Log auftauchen ───────────────

def test_blocked_request_is_logged_as_failure(llmproxy_module):
    """Der 503 aus dem Lock landete nirgends — bei taeglich stundenlangem
    ComfyUI-Lock war unsichtbar, wie viele LLM-Anfragen abgewiesen wurden."""
    llmproxy = llmproxy_module
    llmproxy._ollama_locked = True
    llmproxy._db().execute("DELETE FROM failures WHERE failure_reason='ollama_locked'")
    llmproxy._db().commit()

    with pytest.raises(HTTPException) as exc:
        asyncio.run(llmproxy._guard_ollama_lock(_fake_request("qwen3:14b")))
    assert exc.value.status_code == 503

    row = llmproxy._db().execute(
        "SELECT model, status_code, endpoint FROM failures WHERE failure_reason='ollama_locked' "
        "ORDER BY id DESC LIMIT 1").fetchone()
    assert row == ("qwen3:14b", 503, "/api/chat")
    llmproxy._db().execute("DELETE FROM failures WHERE failure_reason='ollama_locked'")
    llmproxy._db().commit()


def test_passed_through_frontier_request_is_not_logged_as_failure(llmproxy_module, frontier_model):
    llmproxy = llmproxy_module
    llmproxy._ollama_locked = True
    llmproxy._db().execute("DELETE FROM failures WHERE failure_reason='ollama_locked'")
    llmproxy._db().commit()

    asyncio.run(llmproxy._guard_ollama_lock(_fake_request(frontier_model)))

    assert llmproxy._db().execute(
        "SELECT COUNT(*) FROM failures WHERE failure_reason='ollama_locked'").fetchone()[0] == 0
