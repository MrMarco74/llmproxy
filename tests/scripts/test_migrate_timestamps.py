"""scripts/migrate_timestamps.py gegen eine Wegwerf-DB.

Der Altbestand (23k+ Zeilen auf worker) ist naive UTC. Die Migration darf den
Zeitpunkt nicht verschieben, muss `requests.date` auf das lokale Datum ziehen
und beim zweiten Lauf nichts mehr finden.
"""
import sqlite3
import subprocess
import sys
from pathlib import Path

import pytest

_SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "migrate_timestamps.py"


@pytest.fixture
def db(tmp_path):
    path = tmp_path / "llmproxy.db"
    con = sqlite3.connect(path)
    con.executescript("""
        CREATE TABLE requests (id INTEGER PRIMARY KEY, ts TEXT, date TEXT, model TEXT);
        CREATE TABLE failures (id INTEGER PRIMARY KEY, ts TEXT);
        CREATE TABLE notifications (id INTEGER PRIMARY KEY, ts TEXT, read_at TEXT);
        CREATE TABLE admin_actions (id INTEGER PRIMARY KEY, ts TEXT);
    """)
    con.executemany("INSERT INTO requests (ts, date, model) VALUES (?,?,?)", [
        # 22:30 UTC = 00:30 Ortszeit des Folgetags (CEST)
        ("2026-09-13T22:30:00", "2026-09-13", "a"),
        # mittags: Datum bleibt
        ("2026-09-13T10:00:00", "2026-09-13", "b"),
        # schon migriert
        ("2026-09-12T08:00:00+00:00", "2026-09-12", "c"),
    ])
    con.execute("INSERT INTO failures (ts) VALUES ('2026-09-13T11:00:00')")
    con.execute("INSERT INTO notifications (ts, read_at) VALUES ('2026-09-13T11:00:00', NULL)")
    con.execute("INSERT INTO admin_actions (ts) VALUES ('2026-09-13 11:00:00')")
    con.commit()
    con.close()
    return path


def _run(db_path, *extra):
    return subprocess.run([sys.executable, str(_SCRIPT), "--db", str(db_path), *extra],
                          capture_output=True, text=True, check=True)


def _rows(db_path, sql):
    con = sqlite3.connect(db_path)
    try:
        return con.execute(sql).fetchall()
    finally:
        con.close()


def test_dry_run_changes_nothing(db):
    before = _rows(db, "SELECT ts, date FROM requests ORDER BY id")
    out = _run(db)
    assert "Vorschau" in out.stdout
    assert _rows(db, "SELECT ts, date FROM requests ORDER BY id") == before


def test_apply_adds_utc_offset(db):
    _run(db, "--apply")
    assert _rows(db, "SELECT ts FROM requests ORDER BY id")[0][0] == "2026-09-13T22:30:00+00:00"
    assert _rows(db, "SELECT ts FROM failures")[0][0] == "2026-09-13T11:00:00+00:00"


def test_apply_normalises_sqlite_space_separator(db):
    _run(db, "--apply")
    assert _rows(db, "SELECT ts FROM admin_actions")[0][0] == "2026-09-13T11:00:00+00:00"


def test_apply_recomputes_local_date(db):
    _run(db, "--apply", "--tz", "Europe/Berlin")
    dates = [r[0] for r in _rows(db, "SELECT date FROM requests ORDER BY id")]
    assert dates == ["2026-09-14", "2026-09-13", "2026-09-12"]


def test_already_migrated_rows_are_untouched(db):
    _run(db, "--apply")
    assert _rows(db, "SELECT ts FROM requests WHERE model='c'")[0][0] == "2026-09-12T08:00:00+00:00"


def test_second_run_is_a_noop(db):
    _run(db, "--apply")
    snapshot = _rows(db, "SELECT ts, date FROM requests ORDER BY id")
    out = _run(db, "--apply")
    assert _rows(db, "SELECT ts, date FROM requests ORDER BY id") == snapshot
    assert "0 Timestamps" in out.stdout


def test_null_read_at_stays_null(db):
    _run(db, "--apply")
    assert _rows(db, "SELECT read_at FROM notifications")[0][0] is None


def test_missing_db_is_an_error(tmp_path):
    result = subprocess.run([sys.executable, str(_SCRIPT), "--db", str(tmp_path / "nope.db")],
                            capture_output=True, text=True)
    assert result.returncode == 1
    assert "nicht gefunden" in result.stderr
