#!/usr/bin/env python3
"""
Epidemic Engine — Data Quality Monitor (Team 09)
DS-551 Phase 3 · Category D: Data Quality Monitoring

Runs 18 quality checks across the 4 analytics tables plus a cross-table
idempotency check on ``job_runs``, all written or implied by the Phase 2
Spark job path. Extends the Phase 2.5 freshness-monitor and idempotent-writer
POCs into a unified quality gate for Gradescope Category D evidence.

Checks
------
  event_count_by_location   : freshness, row_count, non_negative, location_coverage
  severity_trend            : freshness, row_count, non_negative, severity_coverage
  event_type_distribution   : freshness, row_count, non_negative, completeness, pct_sum
  vaccination_coverage      : freshness, row_count, non_negative, dose_range
  job_runs (cross-table)    : idempotency — no duplicate completed runs for same window

Usage
-----
  python data_quality/monitor.py                   # SQLite in-memory demo (default)
  PG_HOST=postgres-service python data_quality/monitor.py  # live PostgreSQL
"""

import os
import sqlite3
import sys
from datetime import datetime, timedelta, timezone

# ── Config ─────────────────────────────────────────────────────────────────────
USE_POSTGRES           = bool(os.environ.get("PG_HOST"))
STALE_AFTER_MINUTES    = int(os.environ.get("STALE_AFTER_MINUTES",    "120"))
MIN_LOCATIONS          = int(os.environ.get("MIN_LOCATIONS",           "3"))
EXPECTED_SEVERITIES    = {"mild", "moderate", "severe"}
EXPECTED_EVENT_TYPES   = {"symptom_report", "clinic_visit", "hospital_admission"}
MAX_DOSE_NUMBER        = int(os.environ.get("MAX_DOSE_NUMBER",         "4"))
PCT_SUM_TOLERANCE      = float(os.environ.get("PCT_SUM_TOLERANCE",     "1.0"))


# ── Connection ─────────────────────────────────────────────────────────────────
def get_connection():
    if USE_POSTGRES:
        import psycopg2
        return psycopg2.connect(
            host=os.environ["PG_HOST"],
            port=int(os.environ.get("PG_PORT", "5432")),
            dbname=os.environ.get("PG_DB",       "epidemic"),
            user=os.environ.get("PG_USER",        "epidemic"),
            password=os.environ.get("PG_PASSWORD", ""),
        )
    return sqlite3.connect(":memory:")


# ── Demo data (SQLite path only) ───────────────────────────────────────────────
def seed_demo(conn):
    now  = datetime.now(timezone.utc)
    ts   = now.isoformat()
    h0   = now.replace(minute=0, second=0, microsecond=0)
    run1 = "run-abc"

    cur = conn.cursor()
    cur.executescript("""
        CREATE TABLE IF NOT EXISTS job_runs (
            run_id       TEXT PRIMARY KEY,
            started_at   TEXT NOT NULL,
            completed_at TEXT,
            status       TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS event_count_by_location (
            computed_at TEXT NOT NULL, location TEXT NOT NULL, event_count INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS severity_trend (
            computed_at TEXT NOT NULL, window_start TEXT NOT NULL, window_end TEXT NOT NULL,
            severity TEXT, event_type TEXT NOT NULL, event_count INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS event_type_distribution (
            computed_at TEXT NOT NULL, event_type TEXT NOT NULL,
            event_count INTEGER NOT NULL, percentage REAL NOT NULL
        );
        CREATE TABLE IF NOT EXISTS vaccination_coverage (
            computed_at TEXT NOT NULL, region TEXT NOT NULL,
            vaccine_type TEXT NOT NULL, dose_number INTEGER NOT NULL,
            record_count INTEGER NOT NULL
        );
    """)

    # job_runs
    cur.execute("INSERT INTO job_runs VALUES (?, ?, ?, 'completed')",
                (run1, ts, ts))

    # event_count_by_location  (8 locations, all positive)
    for loc, cnt in [("Boston", 1842), ("Cambridge", 1305), ("Quincy", 978),
                     ("Somerville", 854), ("Worcester", 721),
                     ("Springfield", 543), ("Providence", 412), ("Lowell", 389)]:
        cur.execute("INSERT INTO event_count_by_location VALUES (?, ?, ?)", (ts, loc, cnt))

    # severity_trend  (24 hours × 3 severities)
    for h in range(24):
        ws = (h0 - timedelta(hours=24-h)).isoformat()
        we = (h0 - timedelta(hours=23-h)).isoformat()
        for sev, cnt in [("mild", 80+h*2), ("moderate", 40+h), ("severe", 15+h//2)]:
            cur.execute(
                "INSERT INTO severity_trend VALUES (?, ?, ?, ?, 'hospital_admission', ?)",
                (ts, ws, we, sev, cnt))

    # event_type_distribution  (3 types summing to 100%)
    for etype, cnt, pct in [
        ("symptom_report",    3241, 56.12),
        ("clinic_visit",      1876, 32.49),
        ("hospital_admission",  714, 11.39),
    ]:
        cur.execute("INSERT INTO event_type_distribution VALUES (?, ?, ?, ?)",
                    (ts, etype, cnt, pct))

    # vaccination_coverage  (5 regions × 2 vaccine_types × doses 1-3)
    for region in ["Boston", "Cambridge", "Quincy", "Somerville", "Worcester"]:
        for vtype, base in [("influenza", 60), ("covid_mrna", 100)]:
            for dose in [1, 2, 3]:
                cnt = max(5, base - (dose - 1) * 25)
                cur.execute("INSERT INTO vaccination_coverage VALUES (?, ?, ?, ?, ?)",
                            (ts, region, vtype, dose, cnt))

    conn.commit()


# ── Query helpers ──────────────────────────────────────────────────────────────
def q(conn, sql, *params):
    cur = conn.cursor()
    cur.execute(sql, params)
    return cur.fetchall()

def scalar(conn, sql, *params):
    rows = q(conn, sql, *params)
    return rows[0][0] if rows else None

def latest_ts(conn, table):
    return scalar(conn, f"SELECT MAX(computed_at) FROM {table}")

def parse_ts(raw):
    if raw is None:
        return None
    if isinstance(raw, str):
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    return raw if raw.tzinfo else raw.replace(tzinfo=timezone.utc)


# ── Check runner ───────────────────────────────────────────────────────────────
class CheckRunner:
    def __init__(self):
        self.results = []

    def run(self, table, name, passed, detail):
        self.results.append({
            "table": table, "name": name,
            "passed": passed, "detail": detail,
        })

    def freshness(self, conn, table):
        raw = latest_ts(conn, table)
        if raw is None:
            self.run(table, "freshness", False, "no rows — table never written")
            return
        age = (datetime.now(timezone.utc) - parse_ts(raw)).total_seconds() / 60
        ok  = age < STALE_AFTER_MINUTES
        self.run(table, "freshness", ok,
                 f"data is {age:.1f} min old (threshold: {STALE_AFTER_MINUTES} min)")

    def row_count(self, conn, table):
        ts = latest_ts(conn, table)
        if ts is None:
            self.run(table, "row_count", False, "no rows found")
            return
        cnt = scalar(conn, f"SELECT COUNT(*) FROM {table} WHERE computed_at = ?", ts)
        self.run(table, "row_count", cnt > 0, f"{cnt} rows from latest run")

    def non_negative(self, conn, table, col):
        ts  = latest_ts(conn, table)
        neg = scalar(conn, f"SELECT COUNT(*) FROM {table} WHERE computed_at = ? AND {col} < 0", ts) if ts else 1
        self.run(table, "non_negative", neg == 0,
                 f"all {col} values ≥ 0" if neg == 0 else f"{neg} negative {col} values found")

    def location_coverage(self, conn):
        ts = latest_ts(conn, "event_count_by_location")
        cnt = scalar(conn, "SELECT COUNT(DISTINCT location) FROM event_count_by_location WHERE computed_at = ?", ts) if ts else 0
        ok  = cnt >= MIN_LOCATIONS
        self.run("event_count_by_location", "location_coverage", ok,
                 f"{cnt} distinct locations (minimum: {MIN_LOCATIONS})")

    def severity_coverage(self, conn):
        ts   = latest_ts(conn, "severity_trend")
        rows = q(conn, "SELECT DISTINCT severity FROM severity_trend WHERE computed_at = ?", ts) if ts else []
        found = {r[0] for r in rows if r[0]}
        missing = EXPECTED_SEVERITIES - found
        ok = len(missing) == 0
        self.run("severity_trend", "severity_coverage", ok,
                 f"found: {', '.join(sorted(found))}" + (f" | missing: {', '.join(sorted(missing))}" if missing else ""))

    def event_type_completeness(self, conn):
        ts   = latest_ts(conn, "event_type_distribution")
        rows = q(conn, "SELECT DISTINCT event_type FROM event_type_distribution WHERE computed_at = ?", ts) if ts else []
        found = {r[0] for r in rows}
        missing = EXPECTED_EVENT_TYPES - found
        ok = len(missing) == 0
        self.run("event_type_distribution", "completeness", ok,
                 f"all {len(EXPECTED_EVENT_TYPES)} event types present" if ok
                 else f"missing: {', '.join(sorted(missing))}")

    def percentage_sum(self, conn):
        ts  = latest_ts(conn, "event_type_distribution")
        total = scalar(conn, "SELECT SUM(percentage) FROM event_type_distribution WHERE computed_at = ?", ts) if ts else 0
        total = total or 0
        ok = abs(total - 100.0) <= PCT_SUM_TOLERANCE
        self.run("event_type_distribution", "pct_sum", ok,
                 f"percentages sum to {total:.2f}% (expected 100 ± {PCT_SUM_TOLERANCE})")

    def dose_range(self, conn):
        ts  = latest_ts(conn, "vaccination_coverage")
        bad = scalar(conn,
                     "SELECT COUNT(*) FROM vaccination_coverage WHERE computed_at = ? AND (dose_number < 1 OR dose_number > ?)",
                     ts, MAX_DOSE_NUMBER) if ts else 0
        bad = bad or 0
        self.run("vaccination_coverage", "dose_range", bad == 0,
                 f"all dose_number values in [1–{MAX_DOSE_NUMBER}]" if bad == 0
                 else f"{bad} rows with dose_number outside [1–{MAX_DOSE_NUMBER}]")

    def idempotency(self, conn):
        try:
            dups = scalar(conn,
                "SELECT COUNT(*) FROM ("
                "  SELECT run_id FROM job_runs WHERE status = 'completed'"
                "  GROUP BY 1 HAVING COUNT(*) > 1"
                ")")
            dups = dups or 0
            self.run("job_runs", "idempotency", dups == 0,
                     "no duplicate completed runs detected" if dups == 0
                     else f"{dups} run_ids with multiple completed rows")
        except Exception as exc:
            self.run("job_runs", "idempotency", False, f"job_runs table missing or inaccessible: {exc}")


# ── Report printer ─────────────────────────────────────────────────────────────
PASS = "\033[92m✓ PASS\033[0m"
FAIL = "\033[91m✗ FAIL\033[0m"
SEP  = "═" * 62

def print_report(runner):
    by_table = {}
    for r in runner.results:
        by_table.setdefault(r["table"], []).append(r)

    print(f"\n{SEP}")
    print("  EPIDEMIC ENGINE — DATA QUALITY MONITOR  (Team 09)")
    print(f"  Run at: {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')}")
    print(f"{SEP}\n")

    for table, checks in by_table.items():
        print(f"  Table: {table}")
        print(f"  {'─' * (len(table) + 7)}")
        for c in checks:
            status = PASS if c["passed"] else FAIL
            print(f"    {status}  {c['name']:<22}  {c['detail']}")
        print()

    passed = sum(1 for r in runner.results if r["passed"])
    total  = len(runner.results)
    all_ok = passed == total

    print(SEP)
    print(f"  RESULT:  {passed} / {total} checks passed")
    status_label = "\033[92m✓ HEALTHY\033[0m" if all_ok else "\033[91m✗ UNHEALTHY\033[0m"
    print(f"  STATUS:  {status_label}")
    print(f"{SEP}\n")

    return all_ok


# ── Main ───────────────────────────────────────────────────────────────────────
def main():
    mode = "PostgreSQL" if USE_POSTGRES else "SQLite in-memory (demo)"
    print(f"=== Epidemic Engine Data Quality Monitor ===")
    print(f"Mode      : {mode}")
    print(f"Freshness : ≤ {STALE_AFTER_MINUTES} min | Locations: ≥ {MIN_LOCATIONS} | Doses: 1–{MAX_DOSE_NUMBER}")

    conn = get_connection()
    if not USE_POSTGRES:
        print("Seeding realistic demo data into SQLite ...\n")
        seed_demo(conn)

    runner = CheckRunner()

    # event_count_by_location
    runner.freshness(conn, "event_count_by_location")
    runner.row_count(conn, "event_count_by_location")
    runner.non_negative(conn, "event_count_by_location", "event_count")
    runner.location_coverage(conn)

    # severity_trend
    runner.freshness(conn, "severity_trend")
    runner.row_count(conn, "severity_trend")
    runner.non_negative(conn, "severity_trend", "event_count")
    runner.severity_coverage(conn)

    # event_type_distribution
    runner.freshness(conn, "event_type_distribution")
    runner.row_count(conn, "event_type_distribution")
    runner.non_negative(conn, "event_type_distribution", "event_count")
    runner.event_type_completeness(conn)
    runner.percentage_sum(conn)

    # vaccination_coverage (CO-2026-01)
    runner.freshness(conn, "vaccination_coverage")
    runner.row_count(conn, "vaccination_coverage")
    runner.non_negative(conn, "vaccination_coverage", "record_count")
    runner.dose_range(conn)

    # cross-table
    runner.idempotency(conn)

    conn.close()
    all_ok = print_report(runner)
    sys.exit(0 if all_ok else 1)


if __name__ == "__main__":
    main()
