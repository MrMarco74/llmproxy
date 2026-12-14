"""Retention: die Aufbewahrungsgrenzen gab es bisher nur als Konstante, die
ausschliesslich der manuelle Admin-Endpunkt /maintenance/cleanup benutzte -- und
der wurde in der Praxis nie aufgerufen (kein Eintrag in admin_actions). Ohne
automatischen Lauf wachsen requests/failures/notifications unbegrenzt."""
import datetime

import pytest


@pytest.fixture(autouse=True)
def _cleanup_rows(llmproxy_module):
    """Die frischen Zeilen ueberleben den Prune absichtlich -- danach muessen
    sie trotzdem weg, die DB der Fixture ist session-weit."""
    yield
    db = llmproxy_module._db()
    db.execute("DELETE FROM requests WHERE model LIKE 'ret-req:%'")
    db.execute("DELETE FROM failures WHERE model LIKE 'ret:%'")
    db.execute("DELETE FROM notifications WHERE event LIKE 'ret_%'")
    db.execute("DELETE FROM admin_actions WHERE action LIKE 'ret_%'")
    db.commit()


def _insert_old_and_new(llmproxy, days_old: int, tag: str):
    """Legt je eine alte und eine frische Zeile pro Tabelle an. `tag` haelt die
    Tests auseinander -- die llmproxy_module-Fixture (und damit die DB) ist
    session-weit, Marker wuerden sich sonst ueberlagern."""
    old_ts = llmproxy._ts(llmproxy._now_utc() - datetime.timedelta(days=days_old))
    old_date = (llmproxy._local_dt() - datetime.timedelta(days=days_old)).date().isoformat()
    new_ts = llmproxy._ts()
    db = llmproxy._db()
    db.execute("INSERT INTO failures (ts, model, failure_reason) VALUES (?,?,?)", [old_ts, f"ret:old:{tag}", "x"])
    db.execute("INSERT INTO failures (ts, model, failure_reason) VALUES (?,?,?)", [new_ts, f"ret:new:{tag}", "x"])
    db.execute("INSERT INTO notifications (ts, event, title, message) VALUES (?,?,?,?)", [old_ts, f"ret_old_{tag}", "t", "m"])
    db.execute("INSERT INTO notifications (ts, event, title, message) VALUES (?,?,?,?)", [new_ts, f"ret_new_{tag}", "t", "m"])
    db.execute("INSERT INTO requests (ts, date, model) VALUES (?,?,?)", [old_ts, old_date, f"ret-req:old:{tag}"])
    db.execute("INSERT INTO requests (ts, date, model) VALUES (?,?,?)", [new_ts, llmproxy._local_date(), f"ret-req:new:{tag}"])
    db.execute("INSERT INTO admin_actions (ts, action, source, detail) VALUES (?,?,?,?)", [old_ts, f"ret_old_{tag}", "test", ""])
    db.execute("INSERT INTO admin_actions (ts, action, source, detail) VALUES (?,?,?,?)", [new_ts, f"ret_new_{tag}", "test", ""])
    db.commit()


def test_prune_removes_rows_older_than_retention(llmproxy_module):
    llmproxy = llmproxy_module
    _insert_old_and_new(llmproxy, days_old=400, tag="removes")

    llmproxy._prune_old_rows()

    db = llmproxy._db()
    assert db.execute("SELECT COUNT(*) FROM failures WHERE model='ret:old:removes'").fetchone()[0] == 0
    assert db.execute("SELECT COUNT(*) FROM notifications WHERE event='ret_old_removes'").fetchone()[0] == 0
    assert db.execute("SELECT COUNT(*) FROM requests WHERE model='ret-req:old:removes'").fetchone()[0] == 0
    assert db.execute("SELECT COUNT(*) FROM admin_actions WHERE action='ret_old_removes'").fetchone()[0] == 0


def test_prune_keeps_recent_rows(llmproxy_module):
    llmproxy = llmproxy_module
    _insert_old_and_new(llmproxy, days_old=400, tag="keeps")

    llmproxy._prune_old_rows()

    db = llmproxy._db()
    assert db.execute("SELECT COUNT(*) FROM failures WHERE model='ret:new:keeps'").fetchone()[0] == 1
    assert db.execute("SELECT COUNT(*) FROM notifications WHERE event='ret_new_keeps'").fetchone()[0] == 1
    assert db.execute("SELECT COUNT(*) FROM requests WHERE model='ret-req:new:keeps'").fetchone()[0] == 1
    assert db.execute("SELECT COUNT(*) FROM admin_actions WHERE action='ret_new_keeps'").fetchone()[0] == 1


def test_prune_reports_deleted_counts_per_table(llmproxy_module):
    llmproxy = llmproxy_module
    _insert_old_and_new(llmproxy, days_old=400, tag="counts")

    deleted = llmproxy._prune_old_rows()

    assert deleted["failures"] >= 1
    assert deleted["requests"] >= 1
    assert deleted["admin_actions"] >= 1


def test_prune_does_not_depend_on_sqlite_now(llmproxy_module):
    """Eine Zeile mit Offset-Timestamp muss genauso erkannt werden wie eine
    ohne -- der Vergleich lief vorher gegen SQLites naives datetime('now')."""
    llmproxy = llmproxy_module
    legacy_naive = (llmproxy._now_utc() - datetime.timedelta(days=400)).isoformat(timespec="seconds")
    db = llmproxy._db()
    db.execute("INSERT INTO failures (ts, model, failure_reason) VALUES (?,?,?)",
               [legacy_naive, "ret:legacy", "x"])
    db.commit()

    llmproxy._prune_old_rows()

    assert db.execute("SELECT COUNT(*) FROM failures WHERE model='ret:legacy'").fetchone()[0] == 0


def test_retention_config_defaults_are_sane(llmproxy_module):
    cfg = llmproxy_module._retention_cfg
    assert cfg["requests_days"] >= 30
    assert cfg["failures_days"] >= 7
    assert cfg["interval_h"] >= 1
