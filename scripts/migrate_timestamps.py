#!/usr/bin/env python3
"""Migriert den Timestamp-Altbestand in /var/lib/llmproxy/llmproxy.db.

Hintergrund: der Proxy-Host läuft auf UTC und schrieb bisher **naive**
Timestamps (`datetime.datetime.now().isoformat()`), also faktisch UTC ohne
Offset. Ab v2.21 schreibt er timezone-aware UTC (`...+00:00`) und die
`date`-Spalte als *lokales* Kalenderdatum (LLMPROXY_TZ, Default Europe/Berlin).

Dieses Skript zieht die alten Zeilen nach:

1. Jede `ts`-/Zeitstempel-Spalte ohne Offset bekommt `+00:00` ergänzt — der Wert
   selbst bleibt derselbe Zeitpunkt, er wird nur explizit.
2. `requests.date` wird aus `requests.ts` neu berechnet (lokales Datum). Ohne
   das liegen Tagesauswertungen für 22:00–24:00 Uhr Ortszeit auf dem Vortag.

Ohne Migration ist der Altbestand nicht falsch, wird aber im Browser um den
Offset verschoben angezeigt (`new Date("...T11:00:00")` ohne Offset = *lokale*
Zeit) und mischt sich mit den neuen Zeilen.

Das Skript ist idempotent: ein zweiter Lauf findet nichts mehr zu tun.
`budgets.date` wird bewusst nicht angefasst — dort gibt es keinen Timestamp, aus
dem sich das lokale Datum rekonstruieren liesse (die Tageszähler laufen ab dem
Deployment einfach auf lokalen Tagesgrenzen weiter).

Aufruf (auf dem Proxy-Host, Service gestoppt oder zumindest ruhig):

    python3 scripts/migrate_timestamps.py            # Vorschau (ändert nichts)
    python3 scripts/migrate_timestamps.py --apply
    python3 scripts/migrate_timestamps.py --apply --db /pfad/zur/llmproxy.db
"""
import argparse
import datetime
import sqlite3
import sys
import zoneinfo
from pathlib import Path

DEFAULT_DB = Path("/var/lib/llmproxy/llmproxy.db")

# Tabelle -> Spalten mit Zeitstempeln
TIMESTAMP_COLUMNS = {
    "requests":         ["ts"],
    "failures":         ["ts"],
    "notifications":    ["ts", "read_at"],
    "admin_actions":    ["ts"],
    "guardrail_events": ["ts"],
    "model_baselines":  ["updated_at"],
    "client_profiles":  ["updated_at"],
    "users":            ["created_at", "last_login_at"],
    "api_keys":         ["created_at", "last_used_at"],
    "secrets":          ["updated_at"],
}


def _table_columns(con: sqlite3.Connection, table: str) -> set[str]:
    try:
        return {row[1] for row in con.execute(f"PRAGMA table_info({table})")}
    except sqlite3.Error:
        return set()


def _naive_count(con: sqlite3.Connection, table: str, column: str) -> int:
    """Zeilen, deren Wert wie ein ISO-Timestamp *ohne* Offset aussieht."""
    return con.execute(
        f"SELECT COUNT(*) FROM {table} "
        f"WHERE {column} IS NOT NULL AND {column} != '' "
        f"  AND {column} NOT LIKE '%+%' AND {column} NOT LIKE '%Z'"
    ).fetchone()[0]


def _add_offset(con: sqlite3.Connection, table: str, column: str, apply: bool) -> int:
    n = _naive_count(con, table, column)
    if n and apply:
        # Der Wert bleibt identisch, er wird nur als UTC gekennzeichnet.
        # 'T' als Trenner vereinheitlichen (SQLite-Altzeilen nutzen teils ' ').
        con.execute(
            f"UPDATE {table} SET {column} = REPLACE({column}, ' ', 'T') || '+00:00' "
            f"WHERE {column} IS NOT NULL AND {column} != '' "
            f"  AND {column} NOT LIKE '%+%' AND {column} NOT LIKE '%Z'"
        )
    return n


def _recompute_dates(con: sqlite3.Connection, tz: zoneinfo.ZoneInfo, apply: bool) -> int:
    """`requests.date` aus `requests.ts` in lokaler Zeit neu setzen."""
    rows = con.execute(
        "SELECT id, ts, date FROM requests WHERE ts IS NOT NULL AND ts != ''"
    ).fetchall()
    updates = []
    for row_id, ts, current in rows:
        try:
            parsed = datetime.datetime.fromisoformat(ts.replace(" ", "T"))
        except ValueError:
            continue
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=datetime.timezone.utc)
        local_date = parsed.astimezone(tz).date().isoformat()
        if local_date != current:
            updates.append((local_date, row_id))
    if updates and apply:
        con.executemany("UPDATE requests SET date = ? WHERE id = ?", updates)
    return len(updates)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--db", type=Path, default=DEFAULT_DB, help=f"DB-Pfad (Default: {DEFAULT_DB})")
    ap.add_argument("--tz", default="Europe/Berlin", help="Zeitzone für die date-Spalte")
    ap.add_argument("--apply", action="store_true", help="Änderungen wirklich schreiben")
    args = ap.parse_args()

    if not args.db.exists():
        print(f"✗ DB nicht gefunden: {args.db}", file=sys.stderr)
        return 1
    try:
        tz = zoneinfo.ZoneInfo(args.tz)
    except Exception as e:
        print(f"✗ Zeitzone {args.tz!r} nicht ladbar: {e}", file=sys.stderr)
        return 1

    con = sqlite3.connect(str(args.db))
    total = 0
    try:
        for table, columns in TIMESTAMP_COLUMNS.items():
            present = _table_columns(con, table)
            if not present:
                continue
            for column in columns:
                if column not in present:
                    continue
                n = _add_offset(con, table, column, args.apply)
                total += n
                if n:
                    print(f"  {table}.{column}: {n} Zeilen ohne Offset")

        changed_dates = _recompute_dates(con, tz, args.apply)
        if changed_dates:
            print(f"  requests.date: {changed_dates} Zeilen auf lokales Datum ({args.tz})")

        if args.apply:
            con.commit()
            print(f"✓ migriert: {total} Timestamps, {changed_dates} Datumsangaben")
        else:
            print(f"Vorschau: {total} Timestamps und {changed_dates} Datumsangaben wären betroffen.")
            print("Mit --apply wirklich schreiben.")
    finally:
        con.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
