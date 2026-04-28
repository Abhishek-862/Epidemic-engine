#!/usr/bin/env python3
"""
Phase 2.5 Feature 2 — Idempotent Analytics Writer (POC)

Wraps the Phase 2 PostgreSQL write logic with:
  1. A job_runs table that tracks each run's state (started | completed | failed).
  2. A DELETE-before-INSERT pattern keyed on computed_at (safe re-runs, no doubling).
  3. A single transaction covering all three analytics table writes + job_runs update.

Demonstrates three scenarios:
  Demo 1 — Normal first run: all three tables written, job_runs shows completed.
  Demo 2 — Idempotent re-run: same computed_at window, row counts stay the same.
  Demo 3 — Crash mid-write: transaction rolls back; re-run produces correct state.

Local demo (default): uses an in-memory SQLite database — no PostgreSQL needed.
Real pipeline: set the PG_HOST environment variable to switch to PostgreSQL.

Usage:
    python idempotent_writer.py               # SQLite demo
    PG_HOST=localhost python idempotent_writer.py  # PostgreSQL
"""

import os
import sqlite3
import uuid
from datetime import datetime, timezone, timedelta

USE_POSTGRES = bool(os.environ.get("PG_HOST"))

ANALYTICS_TABLES = [
    "event_count_by_location",
    "severity_trend",
    "event_type_distribution",
]


def get_connection():
    if USE_POSTGRES:
        import psycopg2
        conn = psycopg2.connect(
            host=os.environ["PG_HOST"],
            port=os.environ.get("PG_PORT", "5432"),
            dbname=os.environ.get("PG_DB", "epidemic"),
            user=os.environ.get("PG_USER", "epidemic"),
            password=os.environ.get("PG_PASSWORD", ""),
        )
        conn.autocommit = False
        return conn
    return sqlite3.connect(":memory:")


def setup_schema(conn):
    cur = conn.cursor()
    cur.executescript("""
        CREATE TABLE IF NOT EXISTS job_runs (
            run_id          TEXT PRIMARY KEY,
            started_at      TEXT NOT NULL,
            completed_at    TEXT,
            events_processed INTEGER,
            status          TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS event_count_by_location (
            computed_at TEXT    NOT NULL,
            location    TEXT    NOT NULL,
            event_count INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS severity_trend (
            computed_at  TEXT    NOT NULL,
            window_start TEXT    NOT NULL,
            window_end   TEXT    NOT NULL,
            severity     TEXT,
            event_type   TEXT    NOT NULL,
            event_count  INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS event_type_distribution (
            computed_at TEXT    NOT NULL,
            event_type  TEXT    NOT NULL,
            event_count INTEGER NOT NULL,
            percentage  REAL    NOT NULL
        );
    """)
    conn.commit()


def begin_run(conn) -> str:
    """Insert a started row into job_runs and return the run_id."""
    run_id = str(uuid.uuid4())[:8]
    now = datetime.now(timezone.utc).isoformat()
    cur = conn.cursor()
    cur.execute(
        "INSERT INTO job_runs (run_id, started_at, status) VALUES (?, ?, 'started')",
        (run_id, now),
    )
    conn.commit()
    return run_id


def idempotent_write(
    conn,
    run_id: str,
    computed_at: str,
    loc_counts: list[tuple],
    severity_rows: list[tuple],
    type_rows: list[tuple],
    crash_after: str | None = None,
):
    """
    Write all three analytics tables atomically using DELETE-before-INSERT.

    The DELETE step removes any existing rows for this computed_at value, making
    re-runs safe: the final table state is identical whether the job ran once or
    ten times for the same time window.

    crash_after: 'location' or 'severity' — raises RuntimeError mid-write to
                 simulate a pod crash for the demo.
    """
    cur = conn.cursor()
    try:
        # Idempotency: clear any previous writes for this computed_at window
        for table in ANALYTICS_TABLES:
            cur.execute(f"DELETE FROM {table} WHERE computed_at = ?", (computed_at,))

        # Write location counts
        for location, count in loc_counts:
            cur.execute(
                "INSERT INTO event_count_by_location VALUES (?, ?, ?)",
                (computed_at, location, count),
            )

        if crash_after == "location":
            raise RuntimeError("Simulated crash after writing location counts!")

        # Write severity trend
        for window_start, window_end, severity, event_type, count in severity_rows:
            cur.execute(
                "INSERT INTO severity_trend VALUES (?, ?, ?, ?, ?, ?)",
                (computed_at, window_start, window_end, severity, event_type, count),
            )

        if crash_after == "severity":
            raise RuntimeError("Simulated crash after writing severity trend!")

        # Write event type distribution
        total = sum(c for _, c in type_rows) or 1
        for event_type, count in type_rows:
            cur.execute(
                "INSERT INTO event_type_distribution VALUES (?, ?, ?, ?)",
                (computed_at, event_type, count, round(count / total * 100, 2)),
            )

        # Mark run complete — same transaction, so this rolls back on any failure
        events_total = sum(c for _, c in loc_counts)
        cur.execute(
            """UPDATE job_runs
               SET completed_at = ?, status = 'completed', events_processed = ?
               WHERE run_id = ?""",
            (datetime.now(timezone.utc).isoformat(), events_total, run_id),
        )

        conn.commit()

    except Exception:
        conn.rollback()
        # Record the failure in a fresh transaction
        fail_cur = conn.cursor()
        fail_cur.execute(
            "UPDATE job_runs SET status = 'failed' WHERE run_id = ?",
            (run_id,),
        )
        conn.commit()
        raise


def row_counts(conn) -> dict[str, int]:
    counts = {}
    for table in ANALYTICS_TABLES:
        cur = conn.cursor()
        cur.execute(f"SELECT COUNT(*) FROM {table}")
        counts[table] = cur.fetchone()[0]
    return counts


def job_run_rows(conn) -> list[tuple]:
    cur = conn.cursor()
    cur.execute("SELECT run_id, status FROM job_runs ORDER BY started_at")
    return cur.fetchall()


def print_state(conn, label: str):
    print(f"\n  [{label}]")
    for table, count in row_counts(conn).items():
        print(f"    {table:<35} {count} rows")
    runs = job_run_rows(conn)
    print(f"    job_runs                            {len(runs)} total")
    for run_id, status in runs:
        print(f"      run_id={run_id}  status={status}")


# ---------------------------------------------------------------------------
# Sample analytics data
# ---------------------------------------------------------------------------
_now = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
COMPUTED_AT  = _now.isoformat()
WINDOW_START = COMPUTED_AT
WINDOW_END   = (_now + timedelta(hours=1)).isoformat()

LOC_COUNTS = [("Boston", 42), ("Cambridge", 18), ("Somerville", 7)]
SEVERITY_ROWS = [
    (WINDOW_START, WINDOW_END, "high",     "symptom_report", 12),
    (WINDOW_START, WINDOW_END, "moderate", "clinic_visit",   15),
]
TYPE_ROWS = [
    ("symptom_report",          42),
    ("clinic_visit",            18),
    ("environmental_conditions", 7),
]


def main():
    print("=== Phase 2.5 Feature 2: Idempotent Analytics Writer ===")
    print(f"Mode: {'PostgreSQL' if USE_POSTGRES else 'SQLite (in-memory demo)'}\n")

    conn = get_connection()
    setup_schema(conn)

    # -------------------------------------------------------------------
    # Demo 1: Normal first run
    # -------------------------------------------------------------------
    print("--- Demo 1: Normal first run ---")
    run1 = begin_run(conn)
    print(f"  Started run: {run1}")
    idempotent_write(conn, run1, COMPUTED_AT, LOC_COUNTS, SEVERITY_ROWS, TYPE_ROWS)
    print(f"  Run {run1} completed.")
    print_state(conn, "After first run — 3 location rows, 2 severity rows, 3 type rows")

    # -------------------------------------------------------------------
    # Demo 2: Re-run with same computed_at — row counts must NOT increase
    # -------------------------------------------------------------------
    print("\n--- Demo 2: Re-run with same computed_at (idempotent) ---")
    run2 = begin_run(conn)
    print(f"  Started run: {run2}")
    idempotent_write(conn, run2, COMPUTED_AT, LOC_COUNTS, SEVERITY_ROWS, TYPE_ROWS)
    print(f"  Run {run2} completed.")
    print_state(conn, "After re-run — counts identical to Demo 1 (no doubling)")

    # -------------------------------------------------------------------
    # Demo 3: Crash mid-write → rollback → clean re-run
    # -------------------------------------------------------------------
    print("\n--- Demo 3: Crash after severity write → rollback → re-run ---")
    run3 = begin_run(conn)
    print(f"  Started run: {run3}")
    try:
        idempotent_write(
            conn, run3, COMPUTED_AT, LOC_COUNTS, SEVERITY_ROWS, TYPE_ROWS,
            crash_after="severity",
        )
    except RuntimeError as exc:
        print(f"  Crash: {exc}")
        print("  Transaction rolled back — tables are unchanged from Demo 2.")
    print_state(conn, "After crash — counts still identical, run3 shows failed")

    print("\n  Re-running after crash...")
    run4 = begin_run(conn)
    idempotent_write(conn, run4, COMPUTED_AT, LOC_COUNTS, SEVERITY_ROWS, TYPE_ROWS)
    print(f"  Run {run4} completed.")
    print_state(conn, "After successful re-run — counts correct, run4 shows completed")

    conn.close()
    print("\n=== All demos complete. ===")


if __name__ == "__main__":
    main()
