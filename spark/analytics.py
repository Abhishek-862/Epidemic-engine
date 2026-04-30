#!/usr/bin/env python3
"""
Phase 2 — Epidemic Engine Analytics (Team 09)

Reads a batch of events from the 3 typed Kafka topics produced by Phase 1,
runs 3 PySpark aggregations in local[*] mode, and writes results to PostgreSQL.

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

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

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
    "kafka-team09.ds551-2026-spring-819f1f.svc.cluster.local:9092",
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
def read_from_kafka(topics: list, batch_size: int) -> list:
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
# Step 2 — Run PySpark analytics
# ---------------------------------------------------------------------------
def run_analytics(spark, events: list):
    records = [
        {
            "event_id":   e.get("event_id", ""),
            "event_type": e.get("event_type", "unknown"),
            "patient_id": e.get("patient_id", ""),
            "timestamp":  e.get("timestamp", ""),
            "location":   e.get("location") or "unknown",
            "severity":   e.get("severity") or "unknown",
        }
        for e in events
    ]

    df = spark.createDataFrame(records)
    df = (
        df.withColumn(
            "event_time",
            F.to_timestamp(F.col("timestamp"), "yyyy-MM-dd'T'HH:mm:ssXXX"),
        )
        .filter(F.col("event_time").isNotNull())
    )

    total = df.count()
    log.info("Events loaded into Spark DataFrame: %d", total)

    # -------------------------------------------------------------------
    # Analytic 1: Event Count by Location
    # -------------------------------------------------------------------
    loc_counts = (
        df.groupBy("location")
          .count()
          .withColumnRenamed("count", "event_count")
          .orderBy(F.desc("event_count"))
    )
    log.info("Analytic 1 — distinct locations: %d", loc_counts.count())

    # -------------------------------------------------------------------
    # Analytic 2: Severity Trend Over Time (1-hour tumbling windows)
    # -------------------------------------------------------------------
    severity_trend = (
        df.withColumn("window_start", F.date_trunc("hour", F.col("event_time")))
          .withColumn("window_end",   F.date_trunc("hour", F.col("event_time")) + F.expr("INTERVAL 1 HOUR"))
          .groupBy("window_start", "window_end", "severity", "event_type")
          .count()
          .withColumnRenamed("count", "event_count")
          .orderBy("window_start", "severity", "event_type")
    )
    log.info("Analytic 2 — severity trend rows: %d", severity_trend.count())

    # -------------------------------------------------------------------
    # Analytic 3: Event Type Distribution
    # -------------------------------------------------------------------
    type_dist = (
        df.groupBy("event_type")
          .count()
          .withColumnRenamed("count", "event_count")
          .withColumn("percentage", F.round(F.col("event_count") / total * 100, 2))
          .orderBy(F.desc("event_count"))
    )
    log.info("Analytic 3 — event type distribution rows: %d", type_dist.count())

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
    from datetime import datetime, timezone
    now = datetime.now(timezone.utc)

    rows = loc_counts.collect()
    if rows:
        execute_values(
            cur,
            "INSERT INTO event_count_by_location (computed_at, location, event_count) VALUES %s",
            [(now, r.location, r.event_count) for r in rows],
        )
        log.info("Wrote %d rows to event_count_by_location", len(rows))

    rows = severity_trend.collect()
    if rows:
        execute_values(
            cur,
            """INSERT INTO severity_trend
                   (computed_at, window_start, window_end, severity, event_type, event_count)
               VALUES %s""",
            [(now, r.window_start, r.window_end, r.severity, r.event_type, r.event_count)
             for r in rows],
        )
        log.info("Wrote %d rows to severity_trend", len(rows))

    rows = type_dist.collect()
    if rows:
        execute_values(
            cur,
            """INSERT INTO event_type_distribution
                   (computed_at, event_type, event_count, percentage)
               VALUES %s""",
            [(now, r.event_type, r.event_count, float(r.percentage)) for r in rows],
        )
        log.info("Wrote %d rows to event_type_distribution", len(rows))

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

    spark = (
        SparkSession.builder
        .master("local[*]")
        .appName("EpidemicAnalytics-team09")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    loc_counts, severity_trend, type_dist = run_analytics(spark, events)
    write_to_postgres(loc_counts, severity_trend, type_dist)

    spark.stop()
    log.info("=== Phase 2 Analytics complete ===")


if __name__ == "__main__":
    main()
