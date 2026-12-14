"""Zeitzonen im Dashboard.

Der Proxy-Host laeuft auf UTC, gelesen wird in Berliner Zeit. Bisher gab das
Dashboard den `ts`-String roh aus (log.html) bzw. schob ihn in `new Date(ts)`
(inference.html) -- ohne Offset interpretiert JS den String als *lokale* Zeit,
also war die Anzeige um den Offset verschoben.

Der Proxy schreibt jetzt aware UTC-Timestamps. Damit Altbestand (naiv, aber
faktisch UTC) im Browser nicht falsch ankommt, normalisiert das Dashboard beim
Ausliefern; die Tagesgrenzen rechnet es in der konfigurierten Zone.
"""
import datetime


def test_naive_legacy_timestamp_is_marked_as_utc(dashboard_module):
    assert dashboard_module._iso_utc("2026-09-13T11:00:00") == "2026-09-13T11:00:00+00:00"


def test_aware_timestamp_is_left_alone(dashboard_module):
    assert dashboard_module._iso_utc("2026-09-13T11:00:00+00:00") == "2026-09-13T11:00:00+00:00"


def test_sqlite_style_timestamp_is_normalised(dashboard_module):
    assert dashboard_module._iso_utc("2026-09-13 11:00:00") == "2026-09-13T11:00:00+00:00"


def test_unparseable_value_is_passed_through(dashboard_module):
    assert dashboard_module._iso_utc("irgendwas") == "irgendwas"
    assert dashboard_module._iso_utc(None) is None


def test_rows_are_normalised_on_the_way_out(dashboard_module):
    rows = [{"ts": "2026-09-13T11:00:00", "model": "x"}, {"ts": "2026-09-13T12:00:00+00:00"}]
    out = dashboard_module._normalise_ts(rows)
    assert out[0]["ts"] == "2026-09-13T11:00:00+00:00"
    assert out[1]["ts"] == "2026-09-13T12:00:00+00:00"
    assert out[0]["model"] == "x"


def test_local_date_matches_the_configured_zone(dashboard_module):
    late = datetime.datetime(2026, 9, 13, 22, 30, tzinfo=datetime.timezone.utc)
    assert dashboard_module._local_date(late) == "2026-09-14"


def test_local_date_window_counts_back_in_local_days(dashboard_module):
    late = datetime.datetime(2026, 9, 13, 22, 30, tzinfo=datetime.timezone.utc)
    assert dashboard_module._local_date(late, days_ago=7) == "2026-09-07"
