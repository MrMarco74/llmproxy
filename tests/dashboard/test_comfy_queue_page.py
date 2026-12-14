"""Dashboard-Seite "ComfyUI-Warteschlange": /comfy-queue und /api/comfy/queue
reichen GET /admin/comfy/queue des Proxys durch; created_by der Reservierungen
sehen nur Admins, ein Proxy-Ausfall ergibt eine Fehlermeldung statt Hängen.
"""
import httpx
import pytest
import respx
from fastapi.testclient import TestClient

PROXY_DATA = {
    "now": 0, "comfyui": {"state": "gestoppt", "running": False, "error": None},
    "queue": {"running": [], "pending": []},
    "jobs": {"open": [], "finished": []},
    "reservations": [{"id": 1, "name": "godot", "zweck": "t", "art": "frei",
                      "start_ts": 0, "end_ts": 1, "created_by": "marco"}],
}


def _login(client, dashboard_module, role):
    with respx.mock(base_url=dashboard_module.PROXY_URL) as mock:
        mock.post("/admin/auth/verify").mock(
            return_value=httpx.Response(200, json={"ok": True, "role": role}))
        client.post("/login", data={"username": "u", "password": "p", "next": "/"},
                    follow_redirects=False)
    return client


@pytest.fixture
def client(dashboard_module):
    return TestClient(dashboard_module.app, base_url="http://testserver")


def test_unauthenticated_api_is_401(client):
    assert client.get("/api/comfy/queue").status_code == 401


@pytest.mark.parametrize("role,sees_creator", [("admin", True), ("viewer", False), ("finance", False)])
def test_api_forwards_and_hides_creator_for_non_admins(client, dashboard_module, role, sees_creator):
    _login(client, dashboard_module, role)
    with respx.mock(base_url=dashboard_module.PROXY_URL) as mock:
        route = mock.get("/admin/comfy/queue").mock(return_value=httpx.Response(200, json=PROXY_DATA))
        r = client.get("/api/comfy/queue")
    assert route.called
    assert r.status_code == 200
    d = r.json()
    assert d["ok"] is True and d["comfyui"]["state"] == "gestoppt"
    assert ("created_by" in d["reservations"][0]) is sees_creator


def test_api_proxy_down_returns_error(client, dashboard_module):
    _login(client, dashboard_module, "viewer")
    with respx.mock(base_url=dashboard_module.PROXY_URL) as mock:
        mock.get("/admin/comfy/queue").mock(side_effect=httpx.ConnectError("down"))
        r = client.get("/api/comfy/queue")
    assert r.status_code == 502 and r.json()["ok"] is False


def test_page_renders_for_viewer(client, dashboard_module):
    _login(client, dashboard_module, "viewer")
    r = client.get("/comfy-queue")
    assert r.status_code == 200
    assert "ComfyUI-Warteschlange" in r.text and "const IS_ADMIN = false" in r.text


def test_template_never_uses_innerhtml():
    from pathlib import Path
    tpl = Path(__file__).resolve().parents[2] / "dashboard" / "templates" / "comfy_queue.html"
    assert "innerHTML" not in tpl.read_text(encoding="utf-8").replace("nie innerHTML", "")
