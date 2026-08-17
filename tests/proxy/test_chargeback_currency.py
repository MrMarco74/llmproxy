"""Exercises the real dual-currency chargeback math in proxy/llmproxy.py:
_model_cost_native, _to_usd_eur, _model_cost_usd_eur -- plus HTTP-level
coverage for the /admin/chargeback/* endpoints those helpers back, which
until now had no test dispatching an actual request through them.
"""
import bcrypt
import pytest
from fastapi.testclient import TestClient


@pytest.fixture(autouse=True)
def _pricing_fixture(llmproxy_module):
    """Swaps in a known pricing config for the duration of each test and
    restores the original afterwards -- these are shared module globals."""
    llmproxy = llmproxy_module
    original = llmproxy._pricing_cfg
    llmproxy._pricing_cfg = {
        "fx": {"usd_to_eur": 0.9, "updated": "2026-01-01", "source": "test"},
        "models": {
            "gpt-usd-model": {"currency": "USD", "input_per_1k": 0.01, "output_per_1k": 0.03},
            "claude-eur-model": {"currency": "EUR", "input_per_1k": 0.02, "output_per_1k": 0.06},
            "free-local-model": {"currency": "USD", "input_per_1k": 0.0, "output_per_1k": 0.0},
        },
        "default": {"currency": "USD", "input_per_1k": 0.0, "output_per_1k": 0.0},
    }
    try:
        yield
    finally:
        llmproxy._pricing_cfg = original


def test_model_cost_native_usd_model(llmproxy_module):
    amount, currency = llmproxy_module._model_cost_native("gpt-usd-model", 1000, 500)
    assert currency == "USD"
    assert amount == pytest.approx(0.01 + 0.015)


def test_model_cost_native_eur_model(llmproxy_module):
    amount, currency = llmproxy_module._model_cost_native("claude-eur-model", 2000, 1000)
    assert currency == "EUR"
    assert amount == pytest.approx(0.04 + 0.06)


def test_unpriced_model_falls_back_to_default_zero_cost(llmproxy_module):
    amount, currency = llmproxy_module._model_cost_native("unknown-model-xyz", 5000, 5000)
    assert amount == 0.0
    assert currency == "USD"


def test_local_model_with_zero_pricing_is_free(llmproxy_module):
    amount, currency = llmproxy_module._model_cost_native("free-local-model", 100000, 100000)
    assert amount == 0.0


def test_to_usd_eur_from_usd_amount(llmproxy_module):
    usd, eur = llmproxy_module._to_usd_eur(10.0, "USD")
    assert usd == 10.0
    assert eur == pytest.approx(9.0)  # 10 * 0.9 fx rate


def test_to_usd_eur_from_eur_amount_converts_back_to_usd(llmproxy_module):
    usd, eur = llmproxy_module._to_usd_eur(9.0, "EUR")
    assert eur == 9.0
    assert usd == pytest.approx(10.0)  # 9 / 0.9 fx rate


def test_model_cost_usd_eur_end_to_end_for_usd_model(llmproxy_module):
    usd, eur = llmproxy_module._model_cost_usd_eur("gpt-usd-model", 1000, 500)
    assert usd == pytest.approx(0.025)
    assert eur == pytest.approx(0.025 * 0.9)


def test_model_cost_usd_eur_end_to_end_for_eur_model(llmproxy_module):
    usd, eur = llmproxy_module._model_cost_usd_eur("claude-eur-model", 2000, 1000)
    assert eur == pytest.approx(0.10)
    assert usd == pytest.approx(0.10 / 0.9)


def test_zero_tokens_yields_zero_cost(llmproxy_module):
    amount, currency = llmproxy_module._model_cost_native("gpt-usd-model", 0, 0)
    assert amount == 0.0


# ── HTTP-level coverage for /admin/chargeback/* ─────────────────────────────

@pytest.fixture
def client(llmproxy_module):
    return TestClient(llmproxy_module.app)


@pytest.fixture
def finance_headers(llmproxy_module):
    return {"X-Chargeback-Token": llmproxy_module._CHARGEBACK_TOKEN}


def test_chargeback_endpoints_reject_without_credentials(client):
    assert client.get("/admin/chargeback/summary").status_code == 403
    assert client.get("/admin/chargeback/drilldown", params={"token_name": "x"}).status_code == 403
    assert client.get("/admin/chargeback/detail").status_code == 403
    assert client.get("/admin/chargeback/pricing").status_code == 403
    assert client.post("/admin/chargeback/pricing", json={}).status_code == 403
    assert client.get("/admin/chargeback/export").status_code == 403


def test_chargeback_summary_reachable_with_finance_credentials(client, finance_headers):
    r = client.get("/admin/chargeback/summary", headers=finance_headers)
    assert r.status_code == 200, r.text
    body = r.json()
    assert "rows" in body and "fx" in body and "unpriced_models" in body


def test_chargeback_drilldown_requires_token_name(client, finance_headers):
    r = client.get("/admin/chargeback/drilldown", headers=finance_headers)
    assert r.status_code == 400
    r = client.get("/admin/chargeback/drilldown", params={"token_name": "some-client"}, headers=finance_headers)
    assert r.status_code == 200, r.text
    assert r.json()["token_name"] == "some-client"


def test_chargeback_detail_reachable_with_finance_credentials(client, finance_headers):
    r = client.get("/admin/chargeback/detail", headers=finance_headers)
    assert r.status_code == 200, r.text
    assert "total" in r.json() and "rows" in r.json()


def test_chargeback_pricing_get_and_set_round_trip(client, finance_headers, llmproxy_module):
    r = client.get("/admin/chargeback/pricing", headers=finance_headers)
    assert r.status_code == 200
    original = r.json()
    try:
        new_cfg = {**original, "models": {**original.get("models", {}),
                                           "test-http-model": {"currency": "USD",
                                                                "input_per_1k": 0.5, "output_per_1k": 1.0}}}
        r = client.post("/admin/chargeback/pricing", json=new_cfg, headers=finance_headers)
        assert r.status_code == 200, r.text
        assert r.json()["ok"] is True
        assert llmproxy_module._pricing_cfg["models"]["test-http-model"]["input_per_1k"] == 0.5
    finally:
        llmproxy_module._pricing_cfg = original


def test_chargeback_export_csv_reachable_with_finance_credentials(client, finance_headers):
    r = client.get("/admin/chargeback/export", params={"view": "summary", "format": "csv"},
                    headers=finance_headers)
    assert r.status_code == 200, r.text
    assert r.headers["content-type"].startswith("text/csv")


def test_chargeback_export_rejects_invalid_view(client, finance_headers):
    r = client.get("/admin/chargeback/export", params={"view": "bogus"}, headers=finance_headers)
    assert r.status_code == 400


def test_chargeback_automation_role_can_read_but_not_write_pricing(client, llmproxy_module):
    # automation role is explicitly excluded from pricing edits (finance/admin
    # only, per the RBAC role design documented next to set_chargeback_pricing)
    # -- it can still read summary/drilldown/detail.
    secret_hash = bcrypt.hashpw(b"autosecret", bcrypt.gensalt()).decode()
    llmproxy_module._db().execute(
        "INSERT INTO api_keys (key_id, secret_hash, owner_type, owner_name, role, created_at, disabled) "
        "VALUES ('kc_httpauto', ?, 'service', 'test', 'automation', '2026-01-01', 0)",
        (secret_hash,),
    )
    llmproxy_module._db().commit()
    try:
        bearer_headers = {"Authorization": "Bearer kc_httpauto.autosecret"}
        assert client.get("/admin/chargeback/summary", headers=bearer_headers).status_code == 200
        assert client.get("/admin/chargeback/pricing", headers=bearer_headers).status_code == 403
    finally:
        llmproxy_module._db().execute("DELETE FROM api_keys WHERE key_id = 'kc_httpauto'")
        llmproxy_module._db().commit()
