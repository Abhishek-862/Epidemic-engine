#!/usr/bin/env python3
"""
Phase 2.5 POC seed — generates synthetic hourly hospital-admission counts
into `hourly_admissions_by_location`.

Stands in for the production rollup that would derive this table from the
typed Kafka topics or from the existing Phase 2 `severity_trend` table.

Run order (see phase25/README.md):
  1. docker compose -f phase25/docker-compose.yml up -d
  2. python phase25/seed.py
  3. python phase25/feature1-forecast/forecast.py
  4. python phase25/feature2-anomaly/anomaly.py
"""
import logging
import math
import os
import random
from datetime import datetime, timedelta, timezone

import psycopg2
from psycopg2.extras import execute_values

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

PG_HOST     = os.environ.get("PG_HOST", "localhost")
PG_PORT     = int(os.environ.get("PG_PORT", "5432"))
PG_DB       = os.environ.get("PG_DB", "epidemic")
PG_USER     = os.environ.get("PG_USER", "epidemic")
PG_PASSWORD = os.environ.get("PG_PASSWORD", "epidemic-pass-team09")

LOCATIONS = ["Boston", "Cambridge", "Somerville", "Brookline", "Quincy"]
DAYS_OF_HISTORY = 31  # 30 days of training + 1 day of "actuals" for anomaly detection
RNG_SEED = 42

SCHEMA_FILE = os.path.join(os.path.dirname(__file__), "schema.sql")


def synthetic_hourly_count(ts: datetime, location_index: int, day_index: int) -> int:
    """One Poisson-ish draw for (ts, location). Encodes:
       - daily peak around 10:00–14:00
       - weekend dip
       - small upward trend across the month
       - per-location baseline differences"""
    base = 8 + 2 * location_index                                 # 8..16
    hour_factor = 1.0 + 0.6 * math.sin((ts.hour - 6) * math.pi / 12)
    weekend_factor = 0.75 if ts.weekday() >= 5 else 1.0
    trend = 1.0 + 0.005 * day_index
    mu = base * hour_factor * weekend_factor * trend
    # Poisson approximation via mean + sqrt(mu) noise — close enough for a POC
    noise = random.gauss(0, math.sqrt(max(mu, 1.0)))
    return max(0, int(round(mu + noise)))


def generate_rows():
    rows = []
    now = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    start = now - timedelta(days=DAYS_OF_HISTORY)
    total_hours = DAYS_OF_HISTORY * 24

    for h in range(total_hours):
        ts = start + timedelta(hours=h)
        day_index = h // 24
        for li, loc in enumerate(LOCATIONS):
            count = synthetic_hourly_count(ts, li, day_index)
            rows.append((ts, loc, count))
    return rows, now


def inject_demo_anomalies(rows, now):
    """Overwrite a few recent hours with deliberately anomalous counts so the
    Feature 2 anomaly detector always has something to find. Marked clearly
    here — production seed/rollup would never do this."""
    by_key = {(ts, loc): i for i, (ts, loc, _) in enumerate(rows)}

    # 1. SEVERE spike: Boston, 1 hour ago, 5x its typical hourly count.
    target1 = (now - timedelta(hours=1), "Boston")
    if target1 in by_key:
        ts, loc, c = rows[by_key[target1]]
        rows[by_key[target1]] = (ts, loc, c * 5 + 30)
        log.info("Injected SEVERE anomaly: Boston @ %s -> %d", ts, rows[by_key[target1]][2])

    # 2. MODERATE drop: Quincy, 2 hours ago, near-zero.
    target2 = (now - timedelta(hours=2), "Quincy")
    if target2 in by_key:
        ts, loc, _ = rows[by_key[target2]]
        rows[by_key[target2]] = (ts, loc, 0)
        log.info("Injected MODERATE anomaly: Quincy @ %s -> 0", ts)


def apply_schema(cur):
    with open(SCHEMA_FILE) as f:
        cur.execute(f.read())
    log.info("Applied phase25/schema.sql")


def main():
    random.seed(RNG_SEED)

    log.info("=== Phase 2.5 POC seed starting ===")
    log.info("Postgres: %s:%s / db=%s user=%s", PG_HOST, PG_PORT, PG_DB, PG_USER)

    conn = psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DB,
        user=PG_USER, password=PG_PASSWORD,
    )
    conn.autocommit = False
    cur = conn.cursor()

    apply_schema(cur)

    rows, now = generate_rows()
    inject_demo_anomalies(rows, now)

    cur.execute("TRUNCATE hourly_admissions_by_location;")
    execute_values(
        cur,
        "INSERT INTO hourly_admissions_by_location (window_start, location, admission_count) VALUES %s",
        rows,
        page_size=1000,
    )
    conn.commit()
    log.info("Inserted %d rows across %d locations / %d hours",
             len(rows), len(LOCATIONS), DAYS_OF_HISTORY * 24)

    cur.close()
    conn.close()
    log.info("=== Seed complete ===")


if __name__ == "__main__":
    main()
