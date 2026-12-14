"""Modellnamen-Aliase.

Zwei echte Faelle aus dem Produktionslog:

* Der `hermes`-Cron fragt `qwen3.6-35b-uncensored-nolimit:IQ3_M` an -- ein Modell,
  das es auf dem GPU-Host nicht (mehr) gibt. Ergebnis: 404, fuenf Retries, der
  Job liefert nichts. Ein Alias auf das installierte Nachfolgemodell loest das.
* `baselinevulnboard` fragt `models/gemini-3.6-flash` an -- genau der Name, der
  in frontier.yaml konfiguriert ist. Googles OpenAI-kompatibler Endpunkt kennt
  aber nur `gemini-3.6-flash` ohne das `models/`-Praefix (das gehoert zur
  *nativen* Gemini-API) und antwortete mit 404. Der Name in der Config bleibt,
  fuer den Upstream wird er abgebildet.
"""
import pytest


@pytest.fixture
def alias_cfg(llmproxy_module):
    llmproxy = llmproxy_module
    old = llmproxy._aliases_cfg
    llmproxy._aliases_cfg = {
        "aliases": {
            "qwen3.6-35b-uncensored-nolimit:IQ3_M": "hf.co/HauhauCS/Qwen3.8-27B:IQ4_XS",
            "llama3.1-8b": "llama3.1:8b",
        }
    }
    try:
        yield llmproxy
    finally:
        llmproxy._aliases_cfg = old


def test_alias_is_resolved(alias_cfg):
    resolved, alias_from = alias_cfg._resolve_model_alias("qwen3.6-35b-uncensored-nolimit:IQ3_M")
    assert resolved == "hf.co/HauhauCS/Qwen3.8-27B:IQ4_XS"
    assert alias_from == "qwen3.6-35b-uncensored-nolimit:IQ3_M"


def test_unknown_name_is_left_alone(alias_cfg):
    resolved, alias_from = alias_cfg._resolve_model_alias("qwen3:14b")
    assert resolved == "qwen3:14b"
    assert alias_from is None


def test_alias_chain_is_not_followed_endlessly(alias_cfg):
    """Ein Alias auf einen Alias darf keine Endlosschleife werden."""
    alias_cfg._aliases_cfg = {"aliases": {"a": "b", "b": "a"}}
    resolved, _ = alias_cfg._resolve_model_alias("a")
    assert resolved in ("a", "b")


def test_empty_config_is_a_noop(llmproxy_module):
    old = llmproxy_module._aliases_cfg
    llmproxy_module._aliases_cfg = {}
    try:
        assert llmproxy_module._resolve_model_alias("qwen3:4b") == ("qwen3:4b", None)
    finally:
        llmproxy_module._aliases_cfg = old


# ── Frontier: Config-Name vs. Upstream-Name ──────────────────────────────────

@pytest.fixture
def gemini_cfg(llmproxy_module):
    llmproxy = llmproxy_module
    old = llmproxy._frontier_cfg
    llmproxy._frontier_cfg = {
        "enabled": True,
        "providers": {
            "gemini": {
                "base_url": "https://generativelanguage.googleapis.com/v1beta/openai",
                "models": ["models/gemini-3.6-flash"],
            },
            "openrouter": {
                "base_url": "https://openrouter.ai/api/v1",
                "models": ["anthropic/claude-3.5-sonnet"],
            },
            "mapped": {
                "base_url": "https://example.test/v1",
                "models": ["friendly-name"],
                "model_map": {"friendly-name": "vendor-internal-id-42"},
            },
        },
    }
    try:
        yield llmproxy
    finally:
        llmproxy._frontier_cfg = old


def test_models_prefix_is_stripped_for_the_upstream(gemini_cfg):
    assert gemini_cfg._frontier_upstream_model("models/gemini-3.6-flash") == "gemini-3.6-flash"


def test_vendor_prefixes_that_belong_to_the_name_are_kept(gemini_cfg):
    """OpenRouter erwartet `anthropic/claude-3.5-sonnet` genau so."""
    assert gemini_cfg._frontier_upstream_model("anthropic/claude-3.5-sonnet") == "anthropic/claude-3.5-sonnet"


def test_explicit_model_map_wins(gemini_cfg):
    assert gemini_cfg._frontier_upstream_model("friendly-name") == "vendor-internal-id-42"


def test_unconfigured_model_is_unchanged(gemini_cfg):
    assert gemini_cfg._frontier_upstream_model("qwen3:14b") == "qwen3:14b"


# ── Verdrahtung: greift der Alias auch im Request-Pfad? ──────────────────────

import httpx          # noqa: E402
import respx          # noqa: E402
from fastapi.testclient import TestClient   # noqa: E402


@pytest.fixture
def alias_client(llmproxy_module, alias_cfg):
    llmproxy = llmproxy_module
    saved = (llmproxy._ollama_locked, llmproxy._gaming_mode, llmproxy._stop_all, llmproxy._client_cfg)
    llmproxy._ollama_locked = False
    llmproxy._gaming_mode = False
    llmproxy._stop_all = False
    llmproxy._client_cfg = {"clients": {"default": {"limit": -1, "models": "*", "blocked": False,
                                                    "frontier_allowed": False}}}
    yield TestClient(llmproxy.app)
    llmproxy._db().execute("DELETE FROM requests WHERE model LIKE 'hf.co/HauhauCS/Qwen3.8-27B%'")
    llmproxy._db().execute("DELETE FROM failures WHERE model LIKE '%uncensored-nolimit%'")
    llmproxy._db().commit()
    (llmproxy._ollama_locked, llmproxy._gaming_mode, llmproxy._stop_all, llmproxy._client_cfg) = saved


@respx.mock
def test_aliased_request_is_forwarded_under_the_real_model_name(llmproxy_module, alias_client):
    route = respx.post(url__regex=r".*/api/chat").mock(return_value=httpx.Response(
        200, json={"model": "hf.co/HauhauCS/Qwen3.8-27B:IQ4_XS",
                   "message": {"role": "assistant", "content": "ok"},
                   "done": True, "prompt_eval_count": 3, "eval_count": 2}))

    resp = alias_client.post("/api/chat", json={
        "model": "qwen3.6-35b-uncensored-nolimit:IQ3_M",
        "messages": [{"role": "user", "content": "x"}], "stream": False})

    assert resp.status_code == 200
    assert route.calls[0].request.read().decode().find("hf.co/HauhauCS/Qwen3.8-27B:IQ4_XS") > -1
    row = llmproxy_module._db().execute(
        "SELECT model, routed_from FROM requests ORDER BY id DESC LIMIT 1").fetchone()
    assert row[0] == "hf.co/HauhauCS/Qwen3.8-27B:IQ4_XS"
    assert row[1] == "qwen3.6-35b-uncensored-nolimit:IQ3_M", "Alias muss im Log nachvollziehbar sein"


# ── Modell-Konsolidierung (config/model_consolidation.yaml) ──────────────────

@pytest.fixture
def consol(llmproxy_module):
    lp = llmproxy_module
    saved = (lp._aliases_cfg, lp._consolidation, lp._model_catalog, lp._client_cfg)
    lp._aliases_cfg = {"aliases": {"alt:1b": "live-ziel:1b"}}
    lp._consolidation = {"qwen3:14b": "gemma4:12b-it-qat", "alt:1b": "gemma4:12b-it-qat",
                         "nolimit": "gross:35b"}
    lp._model_catalog = {0: {"gemma4:12b-it-qat", "qwen3:14b"}}
    lp._client_cfg = {"clients": {"default": {"models": "*"},
                                  "bench": {"models": "*", "bypass_router": True}}}
    yield lp
    lp._aliases_cfg, lp._consolidation, lp._model_catalog, lp._client_cfg = saved


def test_consolidation_redirects_old_name(consol):
    assert consol._resolve_model_alias("qwen3:14b", "app") == ("gemma4:12b-it-qat", "qwen3:14b")


def test_consolidation_skipped_for_bypass_router_client(consol):
    assert consol._resolve_model_alias("qwen3:14b", "bench") == ("qwen3:14b", None)


def test_consolidation_skipped_when_target_not_served(consol):
    assert consol._resolve_model_alias("nolimit", "app") == ("nolimit", None)


def test_live_alias_wins_when_its_target_is_served(consol):
    consol._model_catalog[0].add("live-ziel:1b")
    assert consol._resolve_model_alias("alt:1b", "app") == ("live-ziel:1b", "alt:1b")


def test_consolidation_wins_over_dead_live_alias(consol):
    assert consol._resolve_model_alias("alt:1b", "app") == ("gemma4:12b-it-qat", "alt:1b")


def test_repo_consolidation_file_parses(llmproxy_module):
    m = llmproxy_module._load_consolidation()
    assert m["qwen3:14b"] == "gemma4:12b-it-qat"
    assert m["qwen3.8-27b-hauhau-mtp"] == "qwen3.6-35b-a3b-abliterated-mtp"
    assert "nomic-embed-text" not in m
    # Hermes braucht >= 64k Kontext, das 35B laeuft nur mit 32k
    assert "qwen3.6-35b-uncensored-nolimit:IQ3_M" not in m
    assert "qwen3-coder-30b-a3b-abliterated-64k" not in m
