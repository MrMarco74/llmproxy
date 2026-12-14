"""
llama_adapter — Ollama-API vor einem llama-swap-Upstream.

llmproxy spricht nach oben und nach unten Ollama-API. Zeigt config/upstream.yaml
auf `type: llama`, startet llmproxy diesen Adapter als lokalen Mini-Server
(127.0.0.1) und setzt ihn als Ollama-Upstream. Der Adapter uebersetzt:

  /api/tags, /api/show, /api/ps, /api/version  ← llama-swap /v1/models, /running
  /api/chat, /api/generate (stream/non-stream)  → /v1/chat/completions
  /api/embed, /api/embeddings                   → /v1/embeddings
  keep_alive: 0 (ohne Prompt)                   → POST /api/models/unload/<modell>
  /v1/*                                         → unveraendert durchgereicht
  /api/pull|delete|create|copy|push|blobs       → 501 (llama-swap kennt keine Modellverwaltung)

Modellnamen bleiben die Ollama-Namen (die llama-swap-Konfig nutzt dieselben IDs).
Die Ausgabe-Felder prompt_eval_count/eval_count/total_duration stammen aus
usage bzw. timings, damit Kostenrechnung und Audit unveraendert funktionieren.
"""

import base64
import datetime
import json
import re
import time

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse

# Modellfamilie (Praefix) -> Zusatz an der letzten User-Nachricht bei think:false (Standard: leer, siehe unten).
# Hinweis: chat_template_kwargs.enable_thinking=false wirkt pro Anfrage bei qwen3:1.7b/8b/14b. Die reinen
# Thinking-Modelle (qwen3:4b, qwen3:30b-a3b) ignorieren es (auch /no_think, --reasoning off/-budget 0);
# dort blendet der Adapter bei think:false den Gedankentext nur aus (Denkzeit faellt weiter an).
NOTHINK_SUFFIX = "::nothink"   # Altlast: Modellvarianten mit diesem Suffix werden aus tags/ps ausgeblendet
DEFAULT_NO_THINK: dict = {}

# Ollama-options -> OpenAI/llama.cpp-Felder (num_ctx/num_gpu sind Sache der
# llama-swap-Konfig und werden bewusst verworfen).
_OPTION_MAP = {
    "temperature": "temperature", "top_p": "top_p", "top_k": "top_k", "min_p": "min_p",
    "seed": "seed", "presence_penalty": "presence_penalty",
    "frequency_penalty": "frequency_penalty", "repeat_penalty": "repeat_penalty",
}


def _now_iso() -> str:
    return datetime.datetime.now(datetime.timezone.utc).isoformat().replace("+00:00", "Z")


def _is_unload(keep_alive) -> bool:
    if keep_alive is None or isinstance(keep_alive, bool):
        return False
    if isinstance(keep_alive, (int, float)):
        return keep_alive == 0
    if isinstance(keep_alive, str):
        return keep_alive.strip() in ("0", "0s", "0m", "0h")
    return False


def _details(name: str) -> dict:
    family = name.split(":")[0]
    m = re.search(r"(\d+(?:\.\d+)?)b", name.split(":", 1)[1] if ":" in name else "", re.I)
    return {"parent_model": "", "format": "gguf", "family": family, "families": [family],
            "parameter_size": f"{m.group(1)}B" if m else "", "quantization_level": ""}


def _image_mime(b64: str) -> str:
    if b64.startswith("iVBOR"):
        return "image/png"
    if b64.startswith("R0lG"):
        return "image/gif"
    if b64.startswith("UklG"):
        return "image/webp"
    return "image/jpeg"


def _data_url(img: str) -> str:
    if img.startswith("data:") or img.startswith("http"):
        return img
    return f"data:{_image_mime(img)};base64,{img}"


def _options_to_openai(options: dict) -> dict:
    out = {}
    for k, v in (options or {}).items():
        if k in _OPTION_MAP and v is not None:
            out[_OPTION_MAP[k]] = v
    np_ = (options or {}).get("num_predict")
    if isinstance(np_, int) and np_ > 0:
        out["max_tokens"] = np_
    stop = (options or {}).get("stop")
    if stop:
        out["stop"] = stop
    return out


def _format_to_response_format(fmt):
    if not fmt:
        return None
    if fmt == "json":
        return {"type": "json_object"}
    if isinstance(fmt, dict):
        return {"type": "json_schema",
                "json_schema": {"name": "response", "strict": True, "schema": fmt}}
    return None


def _convert_messages(messages: list) -> list:
    """Ollama-Messages -> OpenAI-Messages (images, tool_calls, tool-Rollen)."""
    out = []
    pending_ids: list[str] = []
    counter = 0
    for m in messages:
        role = m.get("role", "user")
        content = m.get("content") or ""
        if role == "assistant" and m.get("tool_calls"):
            calls = []
            pending_ids = []
            for tc in m["tool_calls"]:
                fn = tc.get("function", {})
                args = fn.get("arguments", {})
                counter += 1
                cid = tc.get("id") or f"call_{counter}"
                pending_ids.append(cid)
                calls.append({"id": cid, "type": "function",
                              "function": {"name": fn.get("name", ""),
                                           "arguments": args if isinstance(args, str) else json.dumps(args)}})
            out.append({"role": "assistant", "content": content, "tool_calls": calls})
            continue
        if role == "tool":
            cid = pending_ids.pop(0) if pending_ids else f"call_{counter or 1}"
            out.append({"role": "tool", "tool_call_id": cid, "content": content})
            continue
        images = m.get("images") or []
        if images:
            parts = [{"type": "text", "text": content}] if content else []
            parts += [{"type": "image_url", "image_url": {"url": _data_url(i)}} for i in images]
            out.append({"role": role, "content": parts})
        else:
            out.append({"role": role, "content": content})
    return out


def _append_to_last_user(messages: list, suffix: str) -> None:
    for m in reversed(messages):
        if m.get("role") != "user":
            continue
        c = m.get("content")
        if isinstance(c, str):
            m["content"] = f"{c} {suffix}".strip()
        elif isinstance(c, list):
            for p in c:
                if p.get("type") == "text":
                    p["text"] = f"{p['text']} {suffix}".strip()
                    return
            c.insert(0, {"type": "text", "text": suffix})
        return


def _tool_calls_to_ollama(tcs: list) -> list:
    out = []
    for tc in tcs or []:
        fn = tc.get("function", {})
        args = fn.get("arguments", {})
        if isinstance(args, str):
            try:
                args = json.loads(args) if args.strip() else {}
            except ValueError:
                args = {"_raw": args}
        out.append({"function": {"name": fn.get("name", ""), "arguments": args}})
    return out


def _finish_reason(fr) -> str:
    return {"length": "length", "stop": "stop", None: "stop"}.get(fr, fr or "stop")


def _stats(usage: dict, timings: dict, wall_ns: int) -> dict:
    usage = usage or {}
    timings = timings or {}
    pt = usage.get("prompt_tokens", timings.get("prompt_n", 0)) or 0
    ct = usage.get("completion_tokens", timings.get("predicted_n", 0)) or 0
    return {
        "total_duration": wall_ns, "load_duration": 0,
        "prompt_eval_count": pt,
        "prompt_eval_duration": int((timings.get("prompt_ms") or 0) * 1e6),
        "eval_count": ct,
        "eval_duration": int((timings.get("predicted_ms") or 0) * 1e6),
    }


def create_app(base_url: str, no_think: dict | None = None, timeout_s: float | None = None) -> FastAPI:
    base = base_url.rstrip("/")
    no_think_map = DEFAULT_NO_THINK if no_think is None else no_think
    app = FastAPI(title="llama_adapter")
    client = httpx.AsyncClient(timeout=httpx.Timeout(connect=10.0, read=timeout_s, write=None, pool=10.0))

    @app.on_event("shutdown")
    async def _close():
        await client.aclose()

    def err(status: int, msg: str) -> JSONResponse:
        return JSONResponse({"error": msg}, status_code=status)

    async def upstream_json(method: str, path: str, **kw):
        try:
            return await client.request(method, f"{base}{path}", **kw)
        except httpx.HTTPError as e:
            return e

    # ── Katalog ──────────────────────────────────────────────────────────────

    async def model_ids() -> list[str] | JSONResponse:
        r = await upstream_json("GET", "/v1/models", timeout=5.0)
        if isinstance(r, Exception):
            return err(502, f"llama-swap nicht erreichbar: {r}")
        if r.status_code != 200:
            return err(502, f"llama-swap /v1/models: HTTP {r.status_code}")
        return [m.get("id") for m in r.json().get("data", [])
                if m.get("id") and not m["id"].endswith(NOTHINK_SUFFIX)]

    @app.get("/api/tags")
    async def tags():
        ids = await model_ids()
        if isinstance(ids, JSONResponse):
            return ids
        ts = _now_iso()
        return {"models": [{"name": i, "model": i, "modified_at": ts, "size": 0, "digest": "",
                            "details": _details(i)} for i in ids]}

    @app.post("/api/show")
    async def show(request: Request):
        body = await request.json()
        name = body.get("model") or body.get("name") or ""
        ids = await model_ids()
        if isinstance(ids, JSONResponse):
            return ids
        if name not in ids:
            return err(404, f"model '{name}' not found")
        caps = ["completion"]
        if "bge" in name or "embed" in name:
            caps = ["embedding"]
        return {"modelfile": "", "parameters": "", "template": "", "details": _details(name),
                "model_info": {}, "capabilities": caps, "modified_at": _now_iso()}

    @app.get("/api/ps")
    async def ps():
        r = await upstream_json("GET", "/running", timeout=3.0)
        if isinstance(r, Exception):
            return err(502, f"llama-swap nicht erreichbar: {r}")
        if r.status_code != 200:
            return err(502, f"llama-swap /running: HTTP {r.status_code}")
        models = []
        for m in r.json().get("running", []):
            name = m.get("model", "")
            if not name or m.get("state", "ready") != "ready":
                continue
            name = name[:-len(NOTHINK_SUFFIX)] if name.endswith(NOTHINK_SUFFIX) else name
            models.append({"name": name, "model": name, "size": 0, "digest": "",
                           "details": _details(name), "expires_at": "", "size_vram": 0})
        return {"models": models}

    @app.get("/api/version")
    async def version():
        return {"version": "0.0.0-llama-swap"}

    async def unload(model: str) -> bool:
        from urllib.parse import quote
        r = await upstream_json("POST", f"/api/models/unload/{quote(model, safe='')}", timeout=60.0)
        return not isinstance(r, Exception) and r.status_code < 300

    # ── Chat / Generate ──────────────────────────────────────────────────────

    def build_request(body: dict, is_chat: bool) -> dict:
        model = body.get("model", "")
        if is_chat:
            messages = _convert_messages(body.get("messages") or [])
        else:
            messages = []
            if body.get("system"):
                messages.append({"role": "system", "content": body["system"]})
            messages.append({"role": "user", "content": body.get("prompt", "")})
            if body.get("images"):
                messages[-1]["images"] = body["images"]
            messages = _convert_messages(messages)
        upstream_model = model
        extra_kwargs = {}
        if body.get("think") is False:
            # wirkt bei Qwen3-Modellen mit Denk-Schalter im Template; reine Thinking-Modelle (qwen3:4b,
            # qwen3:30b-a3b) ignorieren es, dort blendet hide_thinking den Gedankentext aus.
            extra_kwargs = {"chat_template_kwargs": {"enable_thinking": False}}
            for fam, suffix in no_think_map.items():
                if model.startswith(fam) and suffix != NOTHINK_SUFFIX:
                    _append_to_last_user(messages, suffix)
                    break
        req = {"model": upstream_model, "messages": messages, "stream": bool(body.get("stream", True))}
        req.update(extra_kwargs)
        req.update(_options_to_openai(body.get("options") or {}))
        rf = _format_to_response_format(body.get("format"))
        if rf:
            req["response_format"] = rf
        if body.get("tools"):
            req["tools"] = body["tools"]
        if req["stream"]:
            req["stream_options"] = {"include_usage": True}
        return req

    def envelope(model: str, is_chat: bool, content: str, thinking: str, tool_calls: list | None,
                 done: bool, extra: dict | None = None) -> dict:
        d = {"model": model, "created_at": _now_iso()}
        if is_chat:
            msg = {"role": "assistant", "content": content}
            if thinking:
                msg["thinking"] = thinking
            if tool_calls:
                msg["tool_calls"] = tool_calls
            d["message"] = msg
        else:
            d["response"] = content
            if thinking:
                d["thinking"] = thinking
        d["done"] = done
        if extra:
            d.update(extra)
        return d

    async def handle_llm(request: Request, is_chat: bool):
        body = await request.json()
        model = body.get("model", "")
        keep_alive = body.get("keep_alive")
        hide_thinking = body.get("think") is False
        has_input = bool(body.get("messages")) if is_chat else ("prompt" in body and body.get("prompt") != "")
        if _is_unload(keep_alive) and not has_input:
            await unload(model)
            return envelope(model, is_chat, "", "", None, True, {"done_reason": "unload"})

        req = build_request(body, is_chat)
        t0 = time.monotonic()
        unload_after = _is_unload(keep_alive)

        if not req["stream"]:
            r = await upstream_json("POST", "/v1/chat/completions", json=req)
            if isinstance(r, Exception):
                return err(502, f"llama-swap nicht erreichbar: {r}")
            if r.status_code != 200:
                return Response(content=json.dumps({"error": r.text[:2000]}), status_code=r.status_code,
                                media_type="application/json")
            data = r.json()
            choice = (data.get("choices") or [{}])[0]
            msg = choice.get("message") or {}
            extra = {"done_reason": _finish_reason(choice.get("finish_reason"))}
            extra.update(_stats(data.get("usage"), data.get("timings"), int((time.monotonic() - t0) * 1e9)))
            if unload_after:
                await unload(model)
            return envelope(model, is_chat, msg.get("content") or "", "" if hide_thinking else (msg.get("reasoning_content") or ""),
                            _tool_calls_to_ollama(msg.get("tool_calls")), True, extra)

        try:
            up = await client.send(client.build_request("POST", f"{base}/v1/chat/completions", json=req),
                                   stream=True)
        except httpx.HTTPError as e:
            return err(502, f"llama-swap nicht erreichbar: {e}")
        if up.status_code != 200:
            text = (await up.aread()).decode("utf-8", "replace")[:2000]
            await up.aclose()
            return Response(content=json.dumps({"error": text}), status_code=up.status_code,
                            media_type="application/json")

        async def gen():
            finish = None
            usage = timings = None
            tcalls: dict[int, dict] = {}
            try:
                async for line in up.aiter_lines():
                    line = line.strip()
                    if not line.startswith("data:"):
                        continue
                    payload = line[5:].strip()
                    if payload == "[DONE]":
                        break
                    try:
                        d = json.loads(payload)
                    except ValueError:
                        continue
                    usage = d.get("usage") or usage
                    timings = d.get("timings") or timings
                    for ch in d.get("choices") or []:
                        delta = ch.get("delta") or {}
                        content = delta.get("content") or ""
                        thinking = "" if hide_thinking else (delta.get("reasoning_content") or "")
                        for tc in delta.get("tool_calls") or []:
                            slot = tcalls.setdefault(tc.get("index", 0), {"function": {"name": "", "arguments": ""}})
                            fn = tc.get("function") or {}
                            if fn.get("name"):
                                slot["function"]["name"] += fn["name"]
                            if fn.get("arguments"):
                                slot["function"]["arguments"] += fn["arguments"]
                        if ch.get("finish_reason"):
                            finish = ch["finish_reason"]
                        if content or thinking:
                            yield (json.dumps(envelope(model, is_chat, content, thinking, None, False)) + "\n").encode()
                if tcalls:
                    calls = _tool_calls_to_ollama([tcalls[i] for i in sorted(tcalls)])
                    yield (json.dumps(envelope(model, is_chat, "", "", calls, False)) + "\n").encode()
                extra = {"done_reason": _finish_reason(finish)}
                extra.update(_stats(usage, timings, int((time.monotonic() - t0) * 1e9)))
                yield (json.dumps(envelope(model, is_chat, "", "", None, True, extra)) + "\n").encode()
            finally:
                await up.aclose()
                if unload_after:
                    await unload(model)

        return StreamingResponse(gen(), media_type="application/x-ndjson")

    @app.post("/api/chat")
    async def chat(request: Request):
        return await handle_llm(request, True)

    @app.post("/api/generate")
    async def generate(request: Request):
        return await handle_llm(request, False)

    # ── Embeddings ───────────────────────────────────────────────────────────

    async def embed_upstream(model: str, inputs):
        t0 = time.monotonic()
        r = await upstream_json("POST", "/v1/embeddings", json={"model": model, "input": inputs})
        if isinstance(r, Exception):
            return err(502, f"llama-swap nicht erreichbar: {r}"), None, 0
        if r.status_code != 200:
            return Response(content=json.dumps({"error": r.text[:2000]}), status_code=r.status_code,
                            media_type="application/json"), None, 0
        data = r.json()
        vecs = [d.get("embedding", []) for d in sorted(data.get("data", []), key=lambda d: d.get("index", 0))]
        return None, (vecs, (data.get("usage") or {}).get("prompt_tokens", 0)), int((time.monotonic() - t0) * 1e9)

    @app.post("/api/embed")
    async def embed(request: Request):
        body = await request.json()
        model = body.get("model", "")
        e, ok, dur = await embed_upstream(model, body.get("input", ""))
        if e is not None:
            return e
        vecs, pt = ok
        return {"model": model, "embeddings": vecs, "total_duration": dur, "load_duration": 0,
                "prompt_eval_count": pt}

    @app.post("/api/embeddings")
    async def embeddings(request: Request):
        body = await request.json()
        model = body.get("model", "")
        e, ok, _ = await embed_upstream(model, body.get("prompt", ""))
        if e is not None:
            return e
        vecs, _pt = ok
        return {"embedding": vecs[0] if vecs else []}

    # ── Nicht unterstuetzt + Durchreichen ────────────────────────────────────

    @app.api_route("/api/{path:path}", methods=["GET", "POST", "DELETE", "HEAD"])
    async def unsupported(path: str):
        return err(501, f"/api/{path} wird vom llama-swap-Upstream nicht unterstuetzt "
                        "(Modelle werden ueber die llama-swap-Konfiguration verwaltet)")

    @app.api_route("/{path:path}", methods=["GET", "POST", "DELETE", "HEAD"])
    async def passthrough(request: Request, path: str):
        try:
            req = client.build_request(
                request.method, f"{base}/{path}", params=dict(request.query_params),
                content=await request.body(),
                headers={k: v for k, v in request.headers.items()
                         if k.lower() not in ("host", "origin", "referer", "content-length")})
            up = await client.send(req, stream=True)
        except httpx.HTTPError as e:
            return err(502, f"llama-swap nicht erreichbar: {e}")
        headers = {k: v for k, v in up.headers.items()
                   if k.lower() not in ("content-length", "content-encoding", "transfer-encoding")}

        async def gen():
            try:
                async for chunk in up.aiter_bytes():
                    yield chunk
            finally:
                await up.aclose()

        return StreamingResponse(gen(), status_code=up.status_code, headers=headers)

    return app
