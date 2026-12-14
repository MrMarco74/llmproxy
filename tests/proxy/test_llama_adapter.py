"""Ollama-API vor llama-swap (proxy/llama_adapter.py) gegen einen Fake-llama-swap.

Der Fake ist ein echter kleiner HTTP-Server (uvicorn im Thread) und
protokolliert die empfangenen Requests, damit die Uebersetzung (think,
format, images, options) geprueft werden kann.
"""
import json
import socket
import threading
import time

import httpx
import pytest
import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse


def _free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="module")
def fake():
    calls = []
    running = [{"model": "qwen3:4b", "state": "ready"}, {"model": "bge-m3:latest", "state": "starting"}]
    api = FastAPI()

    @api.get("/v1/models")
    async def models():
        return {"data": [{"id": "qwen3:4b"}, {"id": "bge-m3:latest"}, {"id": "gemma3:12b"}]}

    @api.get("/running")
    async def run():
        return {"running": running}

    @api.post("/api/models/unload/{model}")
    async def unload(model: str):
        calls.append(("unload", model))
        return {"msg": "ok"}

    @api.post("/v1/embeddings")
    async def emb(request: Request):
        b = await request.json()
        calls.append(("embeddings", b))
        n = len(b["input"]) if isinstance(b["input"], list) else 1
        return {"data": [{"index": i, "embedding": [0.1 * (i + 1), 0.2]} for i in range(n)],
                "usage": {"prompt_tokens": 7}}

    @api.post("/v1/chat/completions")
    async def chat(request: Request):
        b = await request.json()
        calls.append(("chat", b))
        usage = {"prompt_tokens": 11, "completion_tokens": 5}
        timings = {"prompt_ms": 10.0, "predicted_ms": 50.0}
        if not b.get("stream"):
            return {"choices": [{"finish_reason": "stop", "message": {
                "content": "hallo", "reasoning_content": "denke"}}], "usage": usage, "timings": timings}

        async def sse():
            def ev(d):
                return f"data: {json.dumps(d)}\n\n"
            yield ev({"choices": [{"delta": {"reasoning_content": "ueberl"}}]})
            yield ev({"choices": [{"delta": {"content": "ha"}}]})
            yield ev({"choices": [{"delta": {"content": "llo"}, "finish_reason": "stop"}]})
            yield ev({"choices": [], "usage": usage, "timings": timings})
            yield "data: [DONE]\n\n"
        return StreamingResponse(sse(), media_type="text/event-stream")

    @api.get("/v1/passthru")
    async def passthru():
        return {"ok": True}

    port = _free_port()
    server = uvicorn.Server(uvicorn.Config(api, host="127.0.0.1", port=port, log_level="error"))
    t = threading.Thread(target=server.run, daemon=True)
    t.start()
    for _ in range(100):
        if server.started:
            break
        time.sleep(0.05)
    yield f"http://127.0.0.1:{port}", calls
    server.should_exit = True
    t.join(timeout=5)


@pytest.fixture
async def adapter(fake, llmproxy_module):
    import llama_adapter
    url, calls = fake
    calls.clear()
    app = llama_adapter.create_app(url)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://adapter") as c:
        yield c, calls


def _chat_calls(calls):
    return [c[1] for c in calls if c[0] == "chat"]


async def test_tags(adapter):
    c, _ = adapter
    r = await c.get("/api/tags")
    names = [m["name"] for m in r.json()["models"]]
    assert names == ["qwen3:4b", "bge-m3:latest", "gemma3:12b"]
    m = r.json()["models"][0]
    assert m["model"] == "qwen3:4b" and m["details"]["family"] == "qwen3"
    assert m["details"]["parameter_size"] == "4B"


async def test_show(adapter):
    c, _ = adapter
    assert (await c.post("/api/show", json={"model": "qwen3:4b"})).status_code == 200
    assert (await c.post("/api/show", json={"model": "nix:1b"})).status_code == 404


async def test_ps_only_ready(adapter):
    c, _ = adapter
    models = (await c.get("/api/ps")).json()["models"]
    assert [m["name"] for m in models] == ["qwen3:4b"]


async def test_chat_nonstream(adapter):
    c, calls = adapter
    r = await c.post("/api/chat", json={"model": "qwen3:4b", "stream": False,
                                        "messages": [{"role": "user", "content": "hi"}],
                                        "options": {"temperature": 0.2, "num_predict": 50, "num_ctx": 4096,
                                                    "top_k": 10, "seed": 3, "stop": ["x"]}})
    d = r.json()
    assert d["done"] is True and d["message"]["content"] == "hallo"
    assert d["message"]["thinking"] == "denke"
    assert d["prompt_eval_count"] == 11 and d["eval_count"] == 5 and d["total_duration"] > 0
    assert d["done_reason"] == "stop"
    req = _chat_calls(calls)[-1]
    assert req["temperature"] == 0.2 and req["max_tokens"] == 50 and req["top_k"] == 10
    assert req["seed"] == 3 and req["stop"] == ["x"] and "num_ctx" not in req
    assert req["messages"][-1]["content"] == "hi"      # think nicht gesetzt: unveraendert


async def test_chat_stream(adapter):
    c, calls = adapter
    r = await c.post("/api/chat", json={"model": "qwen3:4b", "messages": [{"role": "user", "content": "hi"}]})
    chunks = [json.loads(l) for l in r.text.splitlines() if l.strip()]
    assert "".join(x["message"]["content"] for x in chunks) == "hallo"
    assert "".join(x["message"].get("thinking", "") for x in chunks) == "ueberl"
    assert [x["done"] for x in chunks] == [False, False, False, True]
    last = chunks[-1]
    assert last["prompt_eval_count"] == 11 and last["eval_count"] == 5
    assert last["eval_duration"] == 50_000_000 and last["done_reason"] == "stop"
    assert _chat_calls(calls)[-1]["stream"] is True


async def test_think_false_blendet_gedankentext_aus(adapter):
    c, calls = adapter
    r = await c.post("/api/chat", json={"model": "qwen3:4b", "stream": False, "think": False,
                                        "messages": [{"role": "user", "content": "frage"}]})
    assert "thinking" not in r.json()["message"]
    assert _chat_calls(calls)[-1]["model"] == "qwen3:4b"
    assert _chat_calls(calls)[-1]["chat_template_kwargs"] == {"enable_thinking": False}
    assert _chat_calls(calls)[-1]["messages"][-1]["content"] == "frage"


async def test_think_false_other_family_and_true_untouched(adapter):
    c, calls = adapter
    await c.post("/api/chat", json={"model": "gemma3:12b", "stream": False, "think": False,
                                    "messages": [{"role": "user", "content": "frage"}]})
    assert _chat_calls(calls)[-1]["messages"][-1]["content"] == "frage"
    assert _chat_calls(calls)[-1]["model"] == "gemma3:12b"
    await c.post("/api/chat", json={"model": "qwen3:4b", "stream": False, "think": True,
                                    "messages": [{"role": "user", "content": "frage"}]})
    assert _chat_calls(calls)[-1]["messages"][-1]["content"] == "frage"


async def test_format_schema_and_json(adapter):
    c, calls = adapter
    schema = {"type": "object", "properties": {"a": {"type": "string"}}}
    await c.post("/api/chat", json={"model": "qwen3:4b", "stream": False, "format": schema,
                                    "messages": [{"role": "user", "content": "x"}]})
    rf = _chat_calls(calls)[-1]["response_format"]
    assert rf["type"] == "json_schema" and rf["json_schema"]["schema"] == schema
    await c.post("/api/chat", json={"model": "qwen3:4b", "stream": False, "format": "json",
                                    "messages": [{"role": "user", "content": "x"}]})
    assert _chat_calls(calls)[-1]["response_format"] == {"type": "json_object"}


async def test_images_become_image_url(adapter):
    c, calls = adapter
    png = "iVBORw0KGgo="
    await c.post("/api/chat", json={"model": "gemma3:12b", "stream": False,
                                    "messages": [{"role": "user", "content": "was?", "images": [png]}]})
    content = _chat_calls(calls)[-1]["messages"][0]["content"]
    assert content[0] == {"type": "text", "text": "was?"}
    assert content[1]["image_url"]["url"] == f"data:image/png;base64,{png}"


async def test_generate(adapter):
    c, calls = adapter
    r = await c.post("/api/generate", json={"model": "qwen3:4b", "prompt": "p", "system": "s", "stream": False})
    d = r.json()
    assert d["response"] == "hallo" and d["eval_count"] == 5 and d["done"] is True
    assert [m["role"] for m in _chat_calls(calls)[-1]["messages"]] == ["system", "user"]


async def test_embed_and_embeddings(adapter):
    c, calls = adapter
    d = (await c.post("/api/embed", json={"model": "bge-m3:latest", "input": ["a", "b"]})).json()
    assert len(d["embeddings"]) == 2 and d["prompt_eval_count"] == 7
    d = (await c.post("/api/embeddings", json={"model": "bge-m3:latest", "prompt": "a"})).json()
    assert d["embedding"] == [0.1, 0.2]


async def test_keep_alive_zero_unloads_without_loading(adapter):
    c, calls = adapter
    r = await c.post("/api/generate", json={"model": "qwen3:4b", "keep_alive": 0})
    assert r.json()["done"] is True and r.json()["done_reason"] == "unload"
    assert ("unload", "qwen3%3A4b") in calls or ("unload", "qwen3:4b") in calls
    assert not _chat_calls(calls)


async def test_unsupported_and_passthrough(adapter):
    c, _ = adapter
    for p in ("/api/pull", "/api/delete", "/api/create"):
        assert (await c.post(p, json={})).status_code == 501
    assert (await c.get("/v1/passthru")).json() == {"ok": True}


async def test_upstream_down_gives_502(llmproxy_module):
    import llama_adapter
    app = llama_adapter.create_app(f"http://127.0.0.1:{_free_port()}")
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://a") as c:
        assert (await c.get("/api/tags")).status_code == 502


def test_upstream_default_is_ollama(llmproxy_module):
    assert llmproxy_module.UPSTREAM_TYPE == "ollama"
    assert llmproxy_module.OLLAMA_UPSTREAM_0.endswith(":11434")
