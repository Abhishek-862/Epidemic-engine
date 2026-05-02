#!/usr/bin/env python3
"""
Epidemic Engine — Advanced Alerter (Team 09)
DS-551 Phase 3 · Category A: Advanced Alerting (300 pts)

Three detection conditions running against the Phase 2 analytics tables:

  1. event_spike          admission_count in latest hour > 2× 6-hour rolling
                          baseline per location (WARNING: >1.5×, CRITICAL: >2×)

  2. severity_escalation  % of severe-classified events in latest batch window
                          exceeds threshold (WARNING: >20%, CRITICAL: >35%)

  3. vaccination_gap      regions where dose-1 count exceeds 2× dose-2 count,
                          indicating patients who did not return for follow-up
                          doses (uses vaccination_coverage from CO-2026-01)

Alert publishing (two channels):
  - Kafka topic ds551-s26.team09.alerts (when KAFKA_BOOTSTRAP is set)
  - pipeline_alerts PostgreSQL / SQLite table (always)

Deduplication:
  Alerts for the same (location, alert_type, window_start) are suppressed
  if a matching row was written to pipeline_alerts within DEDUP_WINDOW_MIN
  minutes, preventing alert storms on repeated runs.

Usage:
  python alerting/alerter.py                         # SQLite demo
  KAFKA_BOOTSTRAP=<host:port> PG_HOST=<host> \\
    python alerting/alerter.py                       # live cluster
"""

import json
import os
import sqlite3
import sys
import uuid
from datetime import datetime, timedelta, timezone

# ── Config ─────────────────────────────────────────────────────────────────────
USE_POSTGRES      = bool(os.environ.get("PG_HOST"))
KAFKA_BOOTSTRAP   = os.environ.get("KAFKA_BOOTSTRAP", "")
KAFKA_ALERT_TOPIC = os.environ.get("KAFKA_ALERT_TOPIC", "ds551-s26.team09.alerts")
TEAM_ID           = os.environ.get("TEAM_ID", "team09")

SPIKE_WARNING_RATIO  = float(os.environ.get("SPIKE_WARNING_RATIO",  "1.5"))
SPIKE_CRITICAL_RATIO = float(os.environ.get("SPIKE_CRITICAL_RATIO", "2.0"))
SPIKE_BASELINE_HOURS = int(os.environ.get("SPIKE_BASELINE_HOURS",   "6"))

SEV_WARNING_PCT  = float(os.environ.get("SEV_WARNING_PCT",  "20.0"))
SEV_CRITICAL_PCT = float(os.environ.get("SEV_CRITICAL_PCT", "35.0"))

VAX_GAP_RATIO    = float(os.environ.get("VAX_GAP_RATIO",    "2.0"))

DEDUP_WINDOW_MIN = int(os.environ.get("DEDUP_WINDOW_MIN", "60"))


# ── Connection ─────────────────────────────────────────────────────────────────
def get_connection():
    if USE_POSTGRES:
        import psycopg2
        conn = psycopg2.connect(
            host=os.environ["PG_HOST"],
            port=int(os.environ.get("PG_PORT", "5432")),
            dbname=os.environ.get("PG_DB",       "epidemic"),
            user=os.environ.get("PG_USER",        "epidemic"),
            password=os.environ.get("PG_PASSWORD", ""),
        )
        conn.autocommit = False
        return conn
    return sqlite3.connect(":memory:")


# ── Demo seed (SQLite only) ────────────────────────────────────────────────────
def seed_demo(conn):
    now = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    ts  = now.isoformat()
    cur = conn.cursor()

    cur.executescript("""
        CREATE TABLE IF NOT EXISTS hourly_admissions_by_location (
            window_start TEXT NOT NULL, location TEXT NOT NULL,
            admission_count INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS severity_trend (
            computed_at TEXT NOT NULL, window_start TEXT NOT NULL,
            window_end TEXT NOT NULL, severity TEXT,
            event_type TEXT NOT NULL, event_count INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS vaccination_coverage (
            computed_at TEXT NOT NULL, region TEXT NOT NULL,
            vaccine_type TEXT NOT NULL, dose_number INTEGER NOT NULL,
            record_count INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS pipeline_alerts (
            alert_id    TEXT PRIMARY KEY,
            alert_type  TEXT NOT NULL,
            severity    TEXT NOT NULL,
            location    TEXT NOT NULL,
            metric_name TEXT NOT NULL,
            current_val REAL NOT NULL,
            threshold   REAL NOT NULL,
            window_start TEXT,
            fired_at    TEXT NOT NULL,
            message     TEXT NOT NULL
        );
    """)

    # hourly_admissions_by_location:
    # 6 baseline hours (normal ~40 admissions) + latest hour spike for Boston
    locations = ["Boston", "Cambridge", "Quincy", "Somerville"]
    baseline  = {"Boston": 42, "Cambridge": 28, "Quincy": 19, "Somerville": 15}
    for h in range(SPIKE_BASELINE_HOURS + 1):
        ws = (now - timedelta(hours=SPIKE_BASELINE_HOURS - h)).isoformat()
        for loc in locations:
            cnt = baseline[loc]
            # Boston latest hour: 4.2× spike → CRITICAL
            if loc == "Boston" and h == SPIKE_BASELINE_HOURS:
                cnt = int(baseline[loc] * 4.2)
            # Cambridge latest hour: 1.7× → WARNING
            elif loc == "Cambridge" and h == SPIKE_BASELINE_HOURS:
                cnt = int(baseline[loc] * 1.7)
            cur.execute(
                "INSERT INTO hourly_admissions_by_location VALUES (?, ?, ?)",
                (ws, loc, cnt))

    # severity_trend: latest computed_at has 38.5% severe → CRITICAL escalation
    for sev, cnt in [("mild", 40), ("moderate", 22), ("severe", 38)]:
        cur.execute(
            "INSERT INTO severity_trend VALUES (?, ?, ?, ?, 'hospital_admission', ?)",
            (ts, ts, (now + timedelta(hours=1)).isoformat(), sev, cnt))

    # vaccination_coverage: Quincy dose-1 >> dose-2 (gap WARNING), others healthy
    for region, d1, d2, d3 in [
        ("Boston",     89, 71, 42),
        ("Cambridge",  54, 46, 28),
        ("Quincy",     61,  9,  2),   # dose-1 ÷ dose-2 ≈ 6.8× → WARNING
        ("Somerville", 29, 24, 14),
    ]:
        for vtype in ["influenza", "covid_mrna"]:
            for dose, cnt in [(1, d1), (2, d2), (3, d3)]:
                cur.execute(
                    "INSERT INTO vaccination_coverage VALUES (?, ?, ?, ?, ?)",
                    (ts, region, vtype, dose, cnt))

    conn.commit()


def ensure_alerts_table(conn):
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS pipeline_alerts (
            alert_id     TEXT PRIMARY KEY,
            alert_type   TEXT NOT NULL,
            severity     TEXT NOT NULL,
            location     TEXT NOT NULL,
            metric_name  TEXT NOT NULL,
            current_val  REAL NOT NULL,
            threshold    REAL NOT NULL,
            window_start TEXT,
            fired_at     TEXT NOT NULL,
            message      TEXT NOT NULL
        )
    """)
    conn.commit()


# ── Kafka publisher ────────────────────────────────────────────────────────────
_producer = None

def get_producer():
    global _producer
    if _producer is not None:
        return _producer
    if not KAFKA_BOOTSTRAP:
        return None
    try:
        from kafka import KafkaProducer
        _producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        )
        return _producer
    except Exception as exc:
        print(f"  [kafka] could not connect: {exc} — falling back to stdout")
        return None


def publish(alert: dict):
    producer = get_producer()
    if producer:
        producer.send(KAFKA_ALERT_TOPIC, value=alert)
        producer.flush()
        print(f"  → Kafka [{KAFKA_ALERT_TOPIC}]: {alert['alert_id']}")
    else:
        print(f"  → stdout (no Kafka): {json.dumps(alert)}")


# ── Deduplication ──────────────────────────────────────────────────────────────
def is_duplicate(conn, alert_type, location, window_start):
    cutoff = (datetime.now(timezone.utc) - timedelta(minutes=DEDUP_WINDOW_MIN)).isoformat()
    cur = conn.cursor()
    cur.execute(
        "SELECT COUNT(*) FROM pipeline_alerts "
        "WHERE alert_type = ? AND location = ? AND window_start = ? AND fired_at >= ?",
        (alert_type, location, window_start or "", cutoff),
    )
    return cur.fetchone()[0] > 0


# ── Alert writer ───────────────────────────────────────────────────────────────
def fire(conn, alert_type, severity, location, metric_name,
         current_val, threshold, window_start, message) -> dict | None:

    if is_duplicate(conn, alert_type, location, window_start):
        return None

    alert = {
        "alert_id":    str(uuid.uuid4())[:8],
        "team_id":     TEAM_ID,
        "alert_type":  alert_type,
        "severity":    severity,
        "location":    location,
        "metric_name": metric_name,
        "current_val": round(current_val, 2),
        "threshold":   round(threshold, 2),
        "window_start": window_start,
        "fired_at":    datetime.now(timezone.utc).isoformat(),
        "message":     message,
    }

    cur = conn.cursor()
    cur.execute(
        "INSERT INTO pipeline_alerts VALUES (?,?,?,?,?,?,?,?,?,?)",
        (alert["alert_id"], alert_type, severity, location, metric_name,
         current_val, threshold, window_start, alert["fired_at"], message),
    )
    conn.commit()
    publish(alert)
    return alert


# ── Detection: 1 — Event Spike ─────────────────────────────────────────────────
def detect_spikes(conn) -> list[dict]:
    cur = conn.cursor()
    # latest window_start present in the table
    cur.execute("SELECT MAX(window_start) FROM hourly_admissions_by_location")
    latest = cur.fetchone()[0]
    if latest is None:
        return []

    baseline_cutoff = (
        datetime.fromisoformat(latest.replace("Z", "+00:00"))
        - timedelta(hours=SPIKE_BASELINE_HOURS)
    ).isoformat() if "T" in latest else latest

    cur.execute("""
        SELECT location, admission_count
          FROM hourly_admissions_by_location
         WHERE window_start = ?
    """, (latest,))
    current = {row[0]: row[1] for row in cur.fetchall()}

    cur.execute("""
        SELECT location, AVG(admission_count)
          FROM hourly_admissions_by_location
         WHERE window_start < ? AND window_start >= ?
         GROUP BY location
    """, (latest, baseline_cutoff))
    baseline = {row[0]: row[1] for row in cur.fetchall()}

    alerts = []
    for loc, cur_cnt in current.items():
        base = baseline.get(loc, 0)
        if base < 1:
            continue
        ratio = cur_cnt / base
        if ratio >= SPIKE_CRITICAL_RATIO:
            sev = "CRITICAL"
        elif ratio >= SPIKE_WARNING_RATIO:
            sev = "WARNING"
        else:
            continue

        threshold = base * (SPIKE_CRITICAL_RATIO if sev == "CRITICAL" else SPIKE_WARNING_RATIO)
        msg = (f"{loc}: admission_count {cur_cnt} is {ratio:.1f}× the "
               f"{SPIKE_BASELINE_HOURS}-hour baseline ({base:.0f}) in window {latest}")
        a = fire(conn, "event_spike", sev, loc,
                 "admission_count", cur_cnt, threshold, latest, msg)
        if a:
            alerts.append(a)
    return alerts


# ── Detection: 2 — Severity Escalation ────────────────────────────────────────
def detect_severity_escalation(conn) -> list[dict]:
    cur = conn.cursor()
    cur.execute("SELECT MAX(computed_at) FROM severity_trend")
    latest = cur.fetchone()[0]
    if latest is None:
        return []

    cur.execute("""
        SELECT severity, SUM(event_count)
          FROM severity_trend
         WHERE computed_at = ?
         GROUP BY severity
    """, (latest,))
    counts = {row[0]: row[1] for row in cur.fetchall() if row[0]}
    total = sum(counts.values()) or 1
    pct_severe = counts.get("severe", 0) / total * 100

    if pct_severe >= SEV_CRITICAL_PCT:
        sev = "CRITICAL"
        threshold = SEV_CRITICAL_PCT
    elif pct_severe >= SEV_WARNING_PCT:
        sev = "WARNING"
        threshold = SEV_WARNING_PCT
    else:
        return []

    msg = (f"Severe events are {pct_severe:.1f}% of total in latest batch "
           f"(threshold: {threshold:.0f}%) — escalation risk")
    a = fire(conn, "severity_escalation", sev, "all_locations",
             "pct_severe", pct_severe, threshold, latest, msg)
    return [a] if a else []


# ── Detection: 3 — Vaccination Gap ────────────────────────────────────────────
def detect_vaccination_gaps(conn) -> list[dict]:
    cur = conn.cursor()
    cur.execute("SELECT MAX(computed_at) FROM vaccination_coverage")
    latest = cur.fetchone()[0]
    if latest is None:
        return []

    cur.execute("""
        SELECT region,
               SUM(CASE WHEN dose_number = 1 THEN record_count ELSE 0 END) AS d1,
               SUM(CASE WHEN dose_number = 2 THEN record_count ELSE 0 END) AS d2
          FROM vaccination_coverage
         WHERE computed_at = ?
         GROUP BY region
    """, (latest,))

    alerts = []
    for region, d1, d2 in cur.fetchall():
        if not d2 or d2 < 1:
            continue
        ratio = d1 / d2
        if ratio < VAX_GAP_RATIO:
            continue
        sev = "CRITICAL" if ratio >= VAX_GAP_RATIO * 2 else "WARNING"
        msg = (f"{region}: {d1} dose-1 vs {d2} dose-2 administrations "
               f"(ratio {ratio:.1f}×, threshold {VAX_GAP_RATIO:.1f}×) — "
               f"follow-up gap detected")
        a = fire(conn, "vaccination_gap", sev, region,
                 "dose1_dose2_ratio", ratio, VAX_GAP_RATIO, latest, msg)
        if a:
            alerts.append(a)
    return alerts


# ── Main ───────────────────────────────────────────────────────────────────────
ICON = {"CRITICAL": "🔴", "WARNING": "🟡"}

def print_alert(a: dict):
    icon = ICON.get(a["severity"], "⚪")
    ts   = a["fired_at"][11:19]
    print(f"\n  [{ts}] {icon} {a['severity']:<9} {a['alert_type']:<24} {a['location']}")
    print(f"           {a['metric_name']} = {a['current_val']}  "
          f"(threshold: {a['threshold']})")
    if a.get("window_start"):
        print(f"           window: {a['window_start']}")
    print(f"           {a['message']}")


def main():
    mode  = "PostgreSQL" if USE_POSTGRES else "SQLite in-memory (demo)"
    kafka = KAFKA_BOOTSTRAP or "disabled (stdout fallback)"
    print(f"=== Epidemic Engine Advanced Alerter === (Team 09)")
    print(f"Mode  : {mode}")
    print(f"Kafka : {kafka}")
    print(f"Rules : spike >{SPIKE_WARNING_RATIO}×/{SPIKE_CRITICAL_RATIO}× | "
          f"severe >{SEV_WARNING_PCT}%/{SEV_CRITICAL_PCT}% | "
          f"vax-gap >{VAX_GAP_RATIO}×")
    print(f"Dedup : {DEDUP_WINDOW_MIN} min window\n")

    conn = get_connection()
    if not USE_POSTGRES:
        print("Seeding demo data with deliberate anomalies ...")
        print("  Boston admissions:  4.2× baseline  → expect CRITICAL spike")
        print("  Cambridge admissions: 1.7× baseline → expect WARNING spike")
        print("  Severity trend:    38.5% severe     → expect CRITICAL escalation")
        print("  Quincy vax dose-1: 6.8× dose-2     → expect WARNING vax gap\n")
        seed_demo(conn)
    else:
        ensure_alerts_table(conn)

    # ── Run 1: detection ──────────────────────────────────────────────────────
    print("─── Run 1: Detection ───────────────────────────────────────────────")
    all_alerts = []
    all_alerts += detect_spikes(conn)
    all_alerts += detect_severity_escalation(conn)
    all_alerts += detect_vaccination_gaps(conn)

    if all_alerts:
        for a in all_alerts:
            print_alert(a)
    else:
        print("  No alerts triggered.")

    n = len(all_alerts)
    print(f"\n  Alerts fired: {n} | DB written: {n} | "
          f"Kafka: {'published' if KAFKA_BOOTSTRAP else 'stdout fallback'}")

    # ── Run 2: deduplication ──────────────────────────────────────────────────
    print("\n─── Run 2: Re-run (deduplication check) ────────────────────────────")
    d_alerts = []
    d_alerts += detect_spikes(conn)
    d_alerts += detect_severity_escalation(conn)
    d_alerts += detect_vaccination_gaps(conn)

    if d_alerts:
        print(f"  {len(d_alerts)} new alert(s) fired.")
    else:
        print(f"  0 new alerts fired — all {n} suppressed by "
              f"{DEDUP_WINDOW_MIN}-min deduplication window. ✓")

    conn.close()
    print("\n=== Alerter complete ===")
    sys.exit(0 if True else 1)


if __name__ == "__main__":
    main()
