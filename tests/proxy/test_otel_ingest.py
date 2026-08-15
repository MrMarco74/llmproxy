"""Exercises _ingest_otel_logs / the /v1/logs OTLP-JSON ingest path: this is
how Claude Code's own OpenTelemetry export (CLAUDE_CODE_ENABLE_TELEMETRY=1)
lets llmproxy log + count tokens for Pro/Max-subscription usage, which
never flows through llmproxy as an actual proxied HTTP request (no API key
llmproxy could see). No upstream/network mocking needed here -- this is a
pure ingest endpoint, not a proxy.
"""
import pytest


def _attr(key, **value):
    return {"key": key, "value": value}


def _log_record(event_name: str, prompt_id: str, **attrs):
    attributes = [_attr("event.name", stringValue=event_name), _attr("prompt.id", stringValue=prompt_id)]
    for k, v in attrs.items():
        if isinstance(v, bool):
            attributes.append(_attr(k, boolValue=v))
        elif isinstance(v, int):
            attributes.append(_attr(k, intValue=v))
        elif isinstance(v, float):
            attributes.append(_attr(k, doubleValue=v))
        else:
            attributes.append(_attr(k, stringValue=v))
    return {"attributes": attributes}


def _otlp_body(*records):
    return {"resourceLogs": [{"scopeLogs": [{"logRecords": list(records)}]}]}


@pytest.fixture(autouse=True)
def _clean_db(llmproxy_module):
    yield
    db = llmproxy_module._db()
    db.execute("DELETE FROM requests")
    db.execute("DELETE FROM budgets")
    db.commit()


def test_otlp_attrs_to_dict_unpacks_typed_values(llmproxy_module):
    attrs = [
        {"key": "model", "value": {"stringValue": "claude-sonnet-4-5"}},
        {"key": "input_tokens", "value": {"intValue": "42"}},
        {"key": "cost_usd", "value": {"doubleValue": 0.0}},
        {"key": "some_flag", "value": {"boolValue": True}},
    ]
    out = llmproxy_module._otlp_attrs_to_dict(attrs)
    assert out == {"model": "claude-sonnet-4-5", "input_tokens": 42, "cost_usd": 0.0, "some_flag": True}


def test_ingest_single_api_request_event_logs_and_counts_tokens(llmproxy_module):
    llmproxy = llmproxy_module
    body = _otlp_body(
        _log_record("api_request", "prompt-1", model="claude-sonnet-4-5",
                     input_tokens=30, output_tokens=12, cache_read_tokens=0, cache_creation_tokens=0,
                     duration_ms=1500),
    )
    n = llmproxy._ingest_otel_logs(body, "alice", "1.2.3.4")
    assert n == 1

    row = llmproxy._db().execute(
        "SELECT model, prompt_tokens, completion_tokens, total_tokens, endpoint, is_frontier "
        "FROM requests"
    ).fetchone()
    assert row == ("claude-sonnet-4-5", 30, 12, 42, "/v1/logs (otel)", 1)

    budget_row = llmproxy._db().execute(
        "SELECT tokens_used, tokens_used_frontier FROM budgets WHERE token_name='alice'"
    ).fetchone()
    assert budget_row == (42, 42)


def test_ingest_groups_prompt_and_response_events_by_prompt_id(llmproxy_module):
    llmproxy = llmproxy_module
    body = _otlp_body(
        _log_record("user_prompt", "prompt-2", prompt="Was ist die Hauptstadt von Frankreich?"),
        _log_record("api_request", "prompt-2", model="claude-sonnet-4-5",
                     input_tokens=15, output_tokens=6, cache_read_tokens=0, cache_creation_tokens=0,
                     duration_ms=800),
        _log_record("assistant_response", "prompt-2", response="Paris."),
    )
    n = llmproxy._ingest_otel_logs(body, "bob", "1.2.3.4")
    assert n == 1

    row = llmproxy._db().execute("SELECT prompt_text, response_text FROM requests").fetchone()
    assert row == ("Was ist die Hauptstadt von Frankreich?", "Paris.")


def test_ingest_includes_cache_tokens_in_total(llmproxy_module):
    llmproxy = llmproxy_module
    body = _otlp_body(
        _log_record("api_request", "prompt-3", model="claude-opus-4-5",
                     input_tokens=10, output_tokens=5, cache_read_tokens=100, cache_creation_tokens=50,
                     duration_ms=500),
    )
    llmproxy._ingest_otel_logs(body, "carol", "1.2.3.4")
    row = llmproxy._db().execute("SELECT total_tokens FROM requests").fetchone()
    assert row == (165,)


def test_ingest_ignores_records_without_api_request_event(llmproxy_module):
    llmproxy = llmproxy_module
    body = _otlp_body(
        _log_record("user_prompt", "prompt-4", prompt="hi"),
        _log_record("session_start", "prompt-4"),
    )
    n = llmproxy._ingest_otel_logs(body, "dave", "1.2.3.4")
    assert n == 0
    assert llmproxy._db().execute("SELECT COUNT(*) FROM requests").fetchone()[0] == 0


def test_ingest_two_independent_prompts_log_two_rows(llmproxy_module):
    llmproxy = llmproxy_module
    body = _otlp_body(
        _log_record("api_request", "prompt-a", model="claude-sonnet-4-5",
                     input_tokens=1, output_tokens=1, cache_read_tokens=0, cache_creation_tokens=0, duration_ms=100),
        _log_record("api_request", "prompt-b", model="claude-sonnet-4-5",
                     input_tokens=2, output_tokens=2, cache_read_tokens=0, cache_creation_tokens=0, duration_ms=100),
    )
    n = llmproxy._ingest_otel_logs(body, "erin", "1.2.3.4")
    assert n == 2
    total = llmproxy._db().execute("SELECT SUM(total_tokens) FROM requests").fetchone()[0]
    assert total == 2 + 4
