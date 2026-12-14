"""Zeitzonen: der Proxy laeuft auf einem UTC-Host, die Auswertung findet in
lokaler Zeit statt. `ts` muss deshalb ein *timezone-aware* UTC-Timestamp sein
(mit explizitem Offset, damit ihn auch JS `new Date()` richtig liest) und die
`date`-Spalte das *lokale* Kalenderdatum, damit Tagesreports und Budgets an der
lokalen Mitternacht schneiden statt an der UTC-Mitternacht."""
import datetime

import pytest


@pytest.fixture(autouse=True)
def _cleanup_rows(llmproxy_module):
    """Die llmproxy_module-Fixture teilt DB und Modulzustand ueber die ganze
    Session -- eigene Zeilen also wieder wegraeumen, sonst sehen sie andere
    Tests (z.B. test_frontier_anthropic, das `SELECT ... FROM requests` ohne
    WHERE liest)."""
    yield
    db = llmproxy_module._db()
    db.execute("DELETE FROM requests WHERE model LIKE 'tz-test%'")
    db.execute("DELETE FROM budgets WHERE token_name='tz-budget-token'")
    db.execute("DELETE FROM notifications WHERE event='tz_probe'")
    db.commit()


def test_ts_is_timezone_aware_utc(llmproxy_module):
    ts = llmproxy_module._ts()
    parsed = datetime.datetime.fromisoformat(ts)
    assert parsed.tzinfo is not None
    assert parsed.utcoffset() == datetime.timedelta(0)


def test_local_date_uses_configured_timezone(llmproxy_module):
    # 2026-09-13 22:30 UTC ist in Europe/Berlin (CEST, +02:00) bereits der 14.
    late = datetime.datetime(2026, 9, 13, 22, 30, tzinfo=datetime.timezone.utc)
    assert llmproxy_module._local_date(late) == "2026-09-14"


def test_local_date_handles_winter_offset(llmproxy_module):
    # 2026-01-15 23:30 UTC ist in Europe/Berlin (CET, +01:00) der 16.
    late = datetime.datetime(2026, 1, 15, 23, 30, tzinfo=datetime.timezone.utc)
    assert llmproxy_module._local_date(late) == "2026-01-16"


def test_parse_ts_treats_legacy_naive_value_as_utc(llmproxy_module):
    parsed = llmproxy_module._parse_ts("2026-09-13T11:00:00")
    assert parsed == datetime.datetime(2026, 9, 13, 11, 0, tzinfo=datetime.timezone.utc)


def test_parse_ts_keeps_offset_of_aware_value(llmproxy_module):
    parsed = llmproxy_module._parse_ts("2026-09-13T13:00:00+02:00")
    assert parsed == datetime.datetime(2026, 9, 13, 11, 0, tzinfo=datetime.timezone.utc)


def test_db_insert_request_writes_aware_ts_and_local_date(llmproxy_module):
    llmproxy = llmproxy_module
    llmproxy._db_insert_request(model="tz-test:1b", prompt_tokens=1, completion_tokens=1,
                                total_tokens=2, client_ip="127.0.0.1", endpoint="/api/chat")
    row = llmproxy._db().execute(
        "SELECT ts, date FROM requests WHERE model='tz-test:1b' ORDER BY id DESC LIMIT 1"
    ).fetchone()
    ts, date = row[0], row[1]
    assert datetime.datetime.fromisoformat(ts).tzinfo is not None
    assert date == llmproxy._local_date()


def test_budget_usage_is_keyed_by_local_date(llmproxy_module):
    llmproxy = llmproxy_module
    llmproxy._add_budget_usage("tz-budget-token", 100)
    row = llmproxy._db().execute(
        "SELECT date FROM budgets WHERE token_name='tz-budget-token'"
    ).fetchone()
    assert row[0] == llmproxy._local_date()


def test_notification_ts_is_timezone_aware(llmproxy_module):
    llmproxy = llmproxy_module
    llmproxy._db().execute(
        "INSERT INTO notifications (ts, event, title, message, priority) VALUES (?,?,?,?,?)",
        [llmproxy._ts(), "tz_probe", "t", "m", "default"])
    llmproxy._db().commit()
    row = llmproxy._db().execute(
        "SELECT ts FROM notifications WHERE event='tz_probe'").fetchone()
    assert datetime.datetime.fromisoformat(row[0]).utcoffset() == datetime.timedelta(0)


def test_retention_cutoff_is_computed_in_python_not_sqlite_now(llmproxy_module):
    """Die Aufraeum-Grenzen duerfen nicht an SQLites `datetime('now')` haengen:
    das liefert naive UTC im Format 'YYYY-MM-DD HH:MM:SS' und vergleicht sich
    mit unseren ISO-Strings ('T'-Trenner, Offset) nur zufaellig richtig."""
    cutoff = llmproxy_module._retention_cutoff_ts(14)
    parsed = datetime.datetime.fromisoformat(cutoff)
    assert parsed.tzinfo is not None
    age = datetime.datetime.now(datetime.timezone.utc) - parsed
    assert datetime.timedelta(days=13, hours=23) < age < datetime.timedelta(days=14, hours=1)
