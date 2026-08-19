"""End-to-end coverage for _proxy_frontier_anthropic: the native
Anthropic-wire-format frontier path used by Claude Code (via the
/v1/messages route). Mocks the upstream httpx client so no real network
call happens, then asserts the important part -- that the request gets
logged (`requests` table) and its real Anthropic token counts get
accumulated into the daily budget (`budgets` table), for both the
non-streaming and streaming response shapes.
"""
import json

import httpx
import pytest
from starlette.requests import Request


def _fake_request():
    scope = {"type": "http", "headers": [], "client": ("1.2.3.4", 12345)}
    return Request(scope)


@pytest.fixture(autouse=True)
def _clean_db(llmproxy_module):
    yield
    db = llmproxy_module._db()
    db.execute("DELETE FROM requests")
    db.execute("DELETE FROM budgets")
    db.commit()


@pytest.mark.asyncio
async def test_non_streaming_request_logs_and_counts_tokens(llmproxy_module, monkeypatch):
    llmproxy = llmproxy_module
    upstream_body = {
        "content": [{"type": "text", "text": "Hallo!"}],
        "usage": {"input_tokens": 37, "output_tokens": 11},
    }

    async def fake_post(url, json=None, headers=None):
        assert url == "https://api.anthropic.com/v1/messages"
        assert headers["x-api-key"] == "test-anthropic-key"
        return httpx.Response(200, json=upstream_body, request=httpx.Request("POST", url))

    monkeypatch.setattr(llmproxy._client, "post", fake_post)

    body = {"model": "claude-sonnet-4-5-test", "messages": [{"role": "user", "content": "Hi"}]}
    resp = await llmproxy._proxy_frontier_anthropic(
        _fake_request(), body, "claude-sonnet-4-5-test", False,
        "1.2.3.4", "claude-code/1.0", 0.1,
        "https://api.anthropic.com", "test-anthropic-key", token_name="alice",
    )
    assert resp.status_code == 200

    row = llmproxy._db().execute(
        "SELECT model, prompt_tokens, completion_tokens, total_tokens, endpoint, is_frontier, response_text "
        "FROM requests"
    ).fetchone()
    assert row == ("claude-sonnet-4-5-test", 37, 11, 48, "/v1/messages", 1, "Hallo!")

    budget_row = llmproxy._db().execute(
        "SELECT tokens_used, tokens_used_frontier FROM budgets WHERE token_name='alice'"
    ).fetchone()
    assert budget_row == (48, 48)


@pytest.mark.asyncio
async def test_streaming_request_logs_and_counts_tokens(llmproxy_module, monkeypatch):
    llmproxy = llmproxy_module

    sse_lines = [
        'data: {"type": "message_start", "message": {"usage": {"input_tokens": 20, "output_tokens": 0}}}',
        'data: {"type": "content_block_start", "content_block": {"type": "text"}}',
        'data: {"type": "content_block_delta", "delta": {"type": "text_delta", "text": "Hal"}}',
        'data: {"type": "content_block_delta", "delta": {"type": "text_delta", "text": "lo!"}}',
        'data: {"type": "message_delta", "usage": {"output_tokens": 5}}',
        'data: {"type": "message_stop"}',
    ]

    class _FakeStreamCtx:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

        async def aiter_lines(self):
            for line in sse_lines:
                yield line

    def fake_stream(method, url, json=None, headers=None):
        assert method == "POST"
        assert url == "https://api.anthropic.com/v1/messages"
        assert headers["x-api-key"] == "test-anthropic-key"
        return _FakeStreamCtx()

    monkeypatch.setattr(llmproxy._client, "stream", fake_stream)

    body = {"model": "claude-sonnet-4-5-test", "messages": [{"role": "user", "content": "Hi"}], "stream": True}
    resp = await llmproxy._proxy_frontier_anthropic(
        _fake_request(), body, "claude-sonnet-4-5-test", True,
        "1.2.3.4", "claude-code/1.0", 0.1,
        "https://api.anthropic.com", "test-anthropic-key", token_name="bob",
    )

    # Drain the StreamingResponse's body iterator so the finally-block
    # logging inside sse() actually runs (mirrors what Starlette does when
    # sending the real response to a client).
    chunks = [c async for c in resp.body_iterator]
    assert "".join(chunks).count("content_block_delta") == 2

    row = llmproxy._db().execute(
        "SELECT prompt_tokens, completion_tokens, total_tokens, response_text FROM requests"
    ).fetchone()
    assert row == (20, 5, 25, "Hallo!")

    budget_row = llmproxy._db().execute(
        "SELECT tokens_used, tokens_used_frontier FROM budgets WHERE token_name='bob'"
    ).fetchone()
    assert budget_row == (25, 25)


@pytest.mark.asyncio
async def test_non_streaming_extended_thinking_is_logged(llmproxy_module, monkeypatch):
    llmproxy = llmproxy_module
    upstream_body = {
        "content": [
            {"type": "thinking", "thinking": "Let me consider..."},
            {"type": "text", "text": "42."},
        ],
        "usage": {"input_tokens": 10, "output_tokens": 6},
    }

    async def fake_post(url, json=None, headers=None):
        return httpx.Response(200, json=upstream_body, request=httpx.Request("POST", url))

    monkeypatch.setattr(llmproxy._client, "post", fake_post)

    body = {"model": "claude-sonnet-4-5-test", "messages": [{"role": "user", "content": "Meaning of life?"}]}
    resp = await llmproxy._proxy_frontier_anthropic(
        _fake_request(), body, "claude-sonnet-4-5-test", False,
        "1.2.3.4", "claude-code/1.0", 0.1,
        "https://api.anthropic.com", "test-anthropic-key", token_name="alice",
    )
    assert resp.status_code == 200

    row = llmproxy._db().execute(
        "SELECT response_text, thinking_text FROM requests"
    ).fetchone()
    assert row == ("42.", "Let me consider...")


@pytest.mark.asyncio
async def test_streaming_extended_thinking_is_logged(llmproxy_module, monkeypatch):
    llmproxy = llmproxy_module

    sse_lines = [
        'data: {"type": "message_start", "message": {"usage": {"input_tokens": 20, "output_tokens": 0}}}',
        'data: {"type": "content_block_start", "content_block": {"type": "thinking"}}',
        'data: {"type": "content_block_delta", "delta": {"type": "thinking_delta", "thinking": "Hmm, "}}',
        'data: {"type": "content_block_delta", "delta": {"type": "thinking_delta", "thinking": "let me think."}}',
        'data: {"type": "content_block_start", "content_block": {"type": "text"}}',
        'data: {"type": "content_block_delta", "delta": {"type": "text_delta", "text": "Hallo!"}}',
        'data: {"type": "message_delta", "usage": {"output_tokens": 5}}',
        'data: {"type": "message_stop"}',
    ]

    class _FakeStreamCtx:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

        async def aiter_lines(self):
            for line in sse_lines:
                yield line

    def fake_stream(method, url, json=None, headers=None):
        return _FakeStreamCtx()

    monkeypatch.setattr(llmproxy._client, "stream", fake_stream)

    body = {"model": "claude-sonnet-4-5-test", "messages": [{"role": "user", "content": "Hi"}], "stream": True}
    resp = await llmproxy._proxy_frontier_anthropic(
        _fake_request(), body, "claude-sonnet-4-5-test", True,
        "1.2.3.4", "claude-code/1.0", 0.1,
        "https://api.anthropic.com", "test-anthropic-key", token_name="bob",
    )
    [c async for c in resp.body_iterator]

    row = llmproxy._db().execute(
        "SELECT response_text, thinking_text FROM requests"
    ).fetchone()
    assert row == ("Hallo!", "Hmm, let me think.")
