"""/ws auf dem ComfyUI-Port gegen einen echten WebSocket-Server.

Bewusst ohne Mock von websockets.connect: dessen Parameternamen haben sich mit
websockets 14 geaendert (extra_headers -> additional_headers), und genau daran
schloss der Proxy jede Verbindung sofort und ohne Meldung. Nur die Zieladresse
wird umgebogen (der Proxy verbindet fest zu Port 8188).
"""
import asyncio
import threading

import pytest
import websockets
from starlette.testclient import TestClient

BIG = b"x" * (3 * 1024 * 1024)   # Vorschaubilder sprengen das 1-MiB-Standardlimit


@pytest.fixture
def fake_comfy(llmproxy_module, monkeypatch):
    """Sendet Status, ein grosses Binaerbild und spiegelt dann eine Nachricht."""
    seen = {}
    ready, loop = threading.Event(), asyncio.new_event_loop()
    stop = loop.create_future()

    async def handler(ws, *_):
        request = getattr(ws, "request", None)
        headers = request.headers if request else ws.request_headers
        seen["x-probe"] = headers.get("x-probe")
        seen["authorization"] = headers.get("authorization")
        await ws.send('{"type": "status"}')
        await ws.send(BIG)
        await ws.send(await ws.recv())
        await ws.wait_closed()

    async def serve():
        async with websockets.serve(handler, "127.0.0.1", 0) as server:
            seen["port"] = server.sockets[0].getsockname()[1]
            ready.set()
            await stop

    thread = threading.Thread(target=loop.run_until_complete, args=(serve(),), daemon=True)
    thread.start()
    assert ready.wait(5)

    real_connect = websockets.connect
    monkeypatch.setattr(llmproxy_module.websockets, "connect",
                        lambda url, **kw: real_connect(f"ws://127.0.0.1:{seen['port']}/ws", **kw))
    monkeypatch.setattr(llmproxy_module, "_comfy_running", True)
    llmproxy_module._token_map["tok-ws"] = "ws-client"
    yield seen
    llmproxy_module._token_map.pop("tok-ws", None)
    loop.call_soon_threadsafe(stop.set_result, None)
    thread.join(5)


def test_ws_relays_both_directions_without_leaking_the_token(llmproxy_module, fake_comfy):
    client = TestClient(llmproxy_module.comfy_app)
    with client.websocket_connect("/ws?clientId=t",
                                  headers={"Authorization": "Bearer tok-ws", "X-Probe": "1"}) as ws:
        assert ws.receive_text() == '{"type": "status"}'
        assert ws.receive_bytes() == BIG
        ws.send_text("ping")
        assert ws.receive_text() == "ping"
    assert fake_comfy["x-probe"] == "1"
    assert fake_comfy["authorization"] is None


def test_ws_upstream_failure_is_logged(llmproxy_module, fake_comfy, monkeypatch, caplog):
    def broken(url, **kw):
        raise OSError("boom")
    monkeypatch.setattr(llmproxy_module.websockets, "connect", broken)
    client = TestClient(llmproxy_module.comfy_app)
    with client.websocket_connect("/ws", headers={"Authorization": "Bearer tok-ws"}) as ws:
        assert ws.receive()["type"] == "websocket.close"
    assert "boom" in caplog.text
