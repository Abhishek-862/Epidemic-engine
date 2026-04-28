#!/usr/bin/env python3
"""
Phase 2.5 Feature 1 — Data Freshness Monitor (POC)

Queries each Phase 2 analytics table for its most recent computed_at timestamp,
classifies the data as fresh / stale / critical / never-run, and writes a summary
row to a pipeline_health table.

Local demo (default): uses an in-memory SQLite database — no PostgreSQL needed.
Real pipeline: set the PG_HOST environment variable to switch to PostgreSQL.

Usage:
    python health_monitor.py               # SQLite demo
    PG_HOST=localhost python health_monitor.py  # PostgreSQL
"""

import json
import os
import sqlite3
from datetime import datetime, timezone, timedelta

STALE_AFTER_MINUTES    = int(os.environ.get("STALE_AFTER_MINUTES",    "30"))
CRITICAL_AFTER_MINUTES = int(os.environ.get("CRITICAL_AFTER_MINUTES", "120"))

ANALYTICS_TABLES = [
    "event_count_by_location",
    "severity_trend",
    "event_type_distribution",
]

USE_POSTGRES = bool(os.environ.get("PG_HOST"))


def get_connection():
    if USE_POSTGRES:
        import psycopg2
        return psycopg2.connect(
            host=os.environ["PG_HOST"],
            port=os.environ.get("PG_PORT", "5432"),
            dbname=os.environ.get("PG_DB", "epidemic"),
            user=os.environ.get("PG_USER", "epidemic"),
            password=os.environ.get("PG_PASSWORD", ""),
        )
    return sqlite3.connect(":memory:")


def setup_demo_schema(conn):
    """Create analytics tables and seed mock data for the local SQLite demo."""
    now = datetime.now(timezone.utc)
    cur = conn.cursor()

    cur.executescript("""
        CREATE TABLE IF NOT EXISTS event_count_by_location (
            computed_at TEXT NOT NULL,
            location    TEXT NOT NULL,
            event_count INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS severity_trend (
            computed_at  TEXT NOT NULL,
            window_start TEXT NOT NULL,
            window_end   TEXT NOT NULL,
            severity     TEXT,
            event_type   TEXT NOT NULL,
            event_count  INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS event_type_distribution (
            computed_at TEXT    NOT NULL,
            event_type  TEXT    NOT NULL,
            event_count INTEGER NOT NULL,
            percentage  REAL    NOT NULL
        );
        CREATE TABLE IF NOT EXISTS pipeline_health (
            checked_at     TEXT NOT NULL,
            overall_status TEXT NOT NULL,
            details        TEXT NOT NULL
        );
    """)

    # event_count_by_location: fresh (written 2 minutes ago)
    fresh_ts = (now - timedelta(minutes=2)).isoformat()
    cur.execute(
        "INSERT INTO event_count_by_location VALUES (?, 'Boston', 42)",
        (fresh_ts,),
    )

    # severity_trend: stale (written 90 minutes ago)
    stale_ts = (now - timedelta(minutes=90)).isoformat()
    cur.execute(
        "INSERT INTO severity_trend VALUES (?, ?, ?, 'high', 'symptom_report', 15)",
        (stale_ts, stale_ts, (now - timedelta(minutes=89)).isoformat()),
    )

    # event_type_distribution: never-run (no rows seeded)

    conn.commit()


def ensure_health_table(conn):
    """Create pipeline_health table if it does not exist (PostgreSQL path)."""
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS pipeline_health (
            checked_at     TIMESTAMPTZ NOT NULL,
            overall_status TEXT        NOT NULL,
            details        TEXT        NOT NULL
        )
    """)
    conn.commit()


def check_freshness(conn) -> tuple[str, dict]:
    """
    Query each analytics table for its most recent computed_at.
    Returns (overall_status, per-table detail dict).
    """
    now = datetime.now(timezone.utc)
    report = {}

    for table in ANALYTICS_TABLES:
        cur = conn.cursor()
        cur.execute(f"SELECT MAX(computed_at) FROM {table}")
        row = cur.fetchone()
        last_raw = row[0] if row else None

        if last_raw is None:
            report[table] = {
                "status": "never-run",
                "last_computed_at": None,
                "age_minutes": None,
            }
            continue

        # psycopg2 returns datetime objects; sqlite3 returns strings
        if isinstance(last_raw, str):
            last_dt = datetime.fromisoformat(last_raw.replace("Z", "+00:00"))
            if last_dt.tzinfo is None:
                last_dt = last_dt.replace(tzinfo=timezone.utc)
        else:
            last_dt = last_raw
            if last_dt.tzinfo is None:
                last_dt = last_dt.replace(tzinfo=timezone.utc)

        age_min = (now - last_dt).total_seconds() / 60

        if age_min < STALE_AFTER_MINUTES:
            status = "fresh"
        elif age_min < CRITICAL_AFTER_MINUTES:
            status = "stale"
        else:
            status = "critical"

        report[table] = {
            "status": status,
            "last_computed_at": last_dt.isoformat(),
            "age_minutes": round(age_min, 1),
        }

    statuses = {v["status"] for v in report.values()}
    if statuses & {"critical", "never-run", "error"}:
        overall = "unhealthy"
    elif "stale" in statuses:
        overall = "degraded"
    else:
        overall = "healthy"

    return overall, report


def write_health_record(conn, overall_status: str, details: dict) -> str:
    """Persist the health check result to pipeline_health. Returns checked_at."""
    checked_at = datetime.now(timezone.utc).isoformat()
    cur = conn.cursor()
    cur.execute(
        "INSERT INTO pipeline_health (checked_at, overall_status, details) VALUES (?, ?, ?)",
        (checked_at, overall_status, json.dumps(details)),
    )
    conn.commit()
    return checked_at


def main():
    print("=== Phase 2.5 Feature 1: Data Freshness Monitor ===")
    print(f"Mode      : {'PostgreSQL' if USE_POSTGRES else 'SQLite (in-memory demo)'}")
    print(f"Thresholds: fresh < {STALE_AFTER_MINUTES} min  |  stale < {CRITICAL_AFTER_MINUTES} min\n")

    conn = get_connection()

    if not USE_POSTGRES:
        print("Seeding demo data into SQLite...")
        setup_demo_schema(conn)
        print("  event_count_by_location : data from  2 min ago  → expect FRESH")
        print("  severity_trend          : data from 90 min ago  → expect STALE")
        print("  event_type_distribution : no rows               → expect NEVER-RUN\n")
    else:
        ensure_health_table(conn)

    overall, report = check_freshness(conn)
    checked_at = write_health_record(conn, overall, report)

    result = {
        "checked_at":     checked_at,
        "overall_status": overall,
        "tables":         report,
    }
    print(json.dumps(result, indent=2))

    print(f"\nOverall pipeline status: {overall.upper()}")
    for table, info in report.items():
        age = f"{info['age_minutes']} min ago" if info.get("age_minutes") is not None else "never"
        print(f"  {table:<35} {info['status'].upper():<12} (last run: {age})")

    conn.close()


if __name__ == "__main__":
    main()
