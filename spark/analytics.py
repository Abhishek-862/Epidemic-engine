#!/usr/bin/env python3
"""
Phase 2 — Epidemic Engine Analytics (Team 09)

Reads a batch of events from the 3 typed Kafka topics produced by Phase 1,
runs 3 pandas aggregations, and writes the results to PostgreSQL.

Analytics:
  1. Event Count by Location      — how many events came from each city
  2. Severity Trend Over Time     — event counts grouped by severity + event_type
                                    in 1-hour tumbling windows
  3. Event Type Distribution      — proportion of each event_type across all events

Run inside the cluster via Kubernetes Job (k8s/spark-job.yaml).
All config comes from env vars injected by the Job manifest.
"""

import json
import logging
import os
import sys
from datetime import datetime, timezone, timedelta

import pandas as pd
from kafka import KafkaConsumer
import psycopg2
from psycopg2.extras import execute_values

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Config (injected as env vars by the Kubernetes Job)
# ---------------------------------------------------------------------------
KAFKA_BOOTSTRAP = os.environ.get(
    "KAFKA_BOOTSTRAP",
    "my-cluster-kafka-bootstrap.ds551-2026-spring-9ab13b.svc.cluster.local:9092",
)
TEAM_ID     = os.environ.get("TEAM_ID", "team09")
BATCH_SIZE  = int(os.environ.get("BATCH_SIZE", "500"))
PG_HOST     = os.environ.get("PG_HOST", "postgres-service")
PG_PORT     = os.environ.get("PG_PORT", "5432")
PG_DB       = os.environ.get("PG_DB", "epidemic")
PG_USER     = os.environ.get("PG_USER", "epidemic")
PG_PASSWORD = os.environ.get("PG_PASSWORD", "")

TOPICS = [
    f"ds551-s26.{TEAM_ID}.symptom_reports",
    f"ds551-s26.{TEAM_ID}.clinic_visits",
    f"ds551-s26.{TEAM_ID}.hospital_admissions",
]


# ---------------------------------------------------------------------------
# Step 1 — Read events from Kafka
# ---------------------------------------------------------------------------
def read_from_kafka(topics: list[str], batch_size: int) -> list[dict]:
    events = []
    for topic in topics:
        log.info("Reading from topic: %s (up to %d events)", topic, batch_size)
        consumer = KafkaConsumer(
            topic,
            bootstrap_servers=KAFKA_BOOTSTRAP,
            auto_offset_reset="earliest",
            enable_auto_commit=False,
            group_id=None,
            value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            consumer_timeout_ms=20000,
        )
        count = 0
        for msg in consumer:
            events.append(msg.value)
            count += 1
            if count >= batch_size:
                break
        consumer.close()
        log.info("  -> read %d events from %s", count, topic)
    log.info("Total events collected: %d", len(events))
    return events


# ---------------------------------------------------------------------------
# Step 2 — Run pandas analytics
# ---------------------------------------------------------------------------
def run_analytics(events: list[dict]):
    df = pd.DataFrame(events)

    # Parse ISO-8601 timestamps into timezone-aware datetime objects
    df["event_time"] = pd.to_datetime(
        df["timestamp"].str.replace("Z", "+00:00", regex=False),
        utc=True, errors="coerce",
    )
    df = df.dropna(subset=["event_time"])
    df["location"] = df.get("location", pd.Series(dtype=str)).fillna("unknown")
    df["severity"]  = df.get("severity",  pd.Series(dtype=str)).fillna("unknown")

    total = len(df)
    log.info("Events loaded into DataFrame: %d", total)

    # -------------------------------------------------------------------
    # Analytic 1: Event Count by Location
    # -------------------------------------------------------------------
    loc_counts = (
        df.groupby("location", as_index=False)
          .size()
          .rename(columns={"size": "event_count"})
          .sort_values("event_count", ascending=False)
    )
    log.info("Analytic 1 — distinct locations: %d", len(loc_counts))

    # -------------------------------------------------------------------
    # Analytic 2: Severity Trend Over Time (1-hour tumbling windows)
    # -------------------------------------------------------------------
    df["window_start"] = df["event_time"].dt.floor("h")
    df["window_end"]   = df["window_start"] + timedelta(hours=1)
    severity_trend = (
        df.groupby(["window_start", "window_end", "severity", "event_type"], as_index=False)
          .size()
          .rename(columns={"size": "event_count"})
          .sort_values(["window_start", "severity", "event_type"])
    )
    log.info("Analytic 2 — severity trend rows: %d", len(severity_trend))

    # -------------------------------------------------------------------
    # Analytic 3: Event Type Distribution
    # -------------------------------------------------------------------
    type_dist = (
        df.groupby("event_type", as_index=False)
          .size()
          .rename(columns={"size": "event_count"})
    )
    type_dist["percentage"] = (type_dist["event_count"] / total * 100).round(2)
    type_dist = type_dist.sort_values("event_count", ascending=False)
    log.info("Analytic 3 — event type distribution rows: %d", len(type_dist))

    return loc_counts, severity_trend, type_dist


# ---------------------------------------------------------------------------
# Step 3 — Write results to PostgreSQL
# ---------------------------------------------------------------------------
def write_to_postgres(loc_counts, severity_trend, type_dist):
    conn = psycopg2.connect(
        host=PG_HOST, port=int(PG_PORT),
        dbname=PG_DB, user=PG_USER, password=PG_PASSWORD,
    )
    cur = conn.cursor()
    now = datetime.now(timezone.utc)

    if not loc_counts.empty:
        execute_values(
            cur,
            "INSERT INTO event_count_by_location (computed_at, location, event_count) VALUES %s",
            [(now, r.location, r.event_count) for r in loc_counts.itertuples()],
        )
        log.info("Wrote %d rows to event_count_by_location", len(loc_counts))

    if not severity_trend.empty:
        execute_values(
            cur,
            """INSERT INTO severity_trend
                   (computed_at, window_start, window_end, severity, event_type, event_count)
               VALUES %s""",
            [
                (now, r.window_start, r.window_end, r.severity, r.event_type, r.event_count)
                for r in severity_trend.itertuples()
            ],
        )
        log.info("Wrote %d rows to severity_trend", len(severity_trend))

    if not type_dist.empty:
        execute_values(
            cur,
            """INSERT INTO event_type_distribution
                   (computed_at, event_type, event_count, percentage)
               VALUES %s""",
            [(now, r.event_type, r.event_count, float(r.percentage))
             for r in type_dist.itertuples()],
        )
        log.info("Wrote %d rows to event_type_distribution", len(type_dist))

    conn.commit()
    cur.close()
    conn.close()
    log.info("All results committed to PostgreSQL.")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main():
    log.info("=== Phase 2 Analytics starting (team=%s) ===", TEAM_ID)
    log.info("Topics: %s", TOPICS)

    events = read_from_kafka(TOPICS, BATCH_SIZE)
    if not events:
        log.warning("No events found in any topic — nothing to analyse.")
        sys.exit(0)

    loc_counts, severity_trend, type_dist = run_analytics(events)
    write_to_postgres(loc_counts, severity_trend, type_dist)

    log.info("=== Phase 2 Analytics complete ===")


if __name__ == "__main__":
    main()
