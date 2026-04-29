#!/usr/bin/env python3
"""
Phase 2.5 — Feature 2 — Forecast-Residual Anomaly Detection

Joins the most recent forecast per (location, target_window_start) from
`admission_forecast` against the actual count from
`hourly_admissions_by_location`, and writes one row to `forecast_anomalies`
for every (location, hour) where the actual fell outside the forecast's
confidence band.

Severity classification by sigma distance from yhat:
    inside band                  → no row written
    outside band, |z| < 2σ       → mild
    2σ ≤ |z| < 3σ                → moderate
    |z| ≥ 3σ                     → severe

σ is approximated from the band width assuming a 95% Prophet/SARIMA interval:
    σ ≈ (yhat_upper - yhat_lower) / (2 * 1.96)

This detector is stateless and idempotent. Re-running it for the same
hour overwrites the existing row (UPSERT keyed on
(location, target_window_start)).

Run via: python phase25/feature2-anomaly/anomaly.py
"""
import logging
import os
import sys
from datetime import datetime, timezone

import psycopg2
from psycopg2.extras import execute_values

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

PG_HOST     = os.environ.get("PG_HOST", "localhost")
PG_PORT     = int(os.environ.get("PG_PORT", "5432"))
PG_DB       = os.environ.get("PG_DB", "epidemic")
PG_USER     = os.environ.get("PG_USER", "epidemic")
PG_PASSWORD = os.environ.get("PG_PASSWORD", "epidemic-pass-team09")

# Z thresholds for severity classification. See module docstring.
Z_MODERATE = 2.0
Z_SEVERE   = 3.0


def classify(z_abs: float) -> str:
    if z_abs >= Z_SEVERE:
        return "severe"
    if z_abs >= Z_MODERATE:
        return "moderate"
    return "mild"


def detect_anomalies(cur):
    """Returns a list of anomaly rows ready for upsert."""
    cur.execute("""
        WITH latest_forecast AS (
            SELECT DISTINCT ON (location, target_window_start)
                   location, target_window_start,
                   yhat, yhat_lower, yhat_upper
              FROM admission_forecast
          ORDER BY location, target_window_start, forecast_made_at DESC
        )
        SELECT a.location,
               a.window_start,
               a.admission_count::double precision  AS actual,
               f.yhat,
               f.yhat_lower,
               f.yhat_upper
          FROM hourly_admissions_by_location a
          JOIN latest_forecast f
            ON a.location = f.location
           AND a.window_start = f.target_window_start
         WHERE a.admission_count < f.yhat_lower
            OR a.admission_count > f.yhat_upper
    """)
    rows = cur.fetchall()
    log.info("Candidate anomalies (outside forecast band): %d", len(rows))

    detected_at = datetime.now(timezone.utc)
    anomalies = []
    for (loc, ts, actual, yhat, lo, hi) in rows:
        # σ approximated from the 95% band width.
        sigma = max((hi - lo) / (2 * 1.96), 1e-6)
        residual = actual - yhat
        z_abs = abs(residual) / sigma
        anomalies.append((
            detected_at, loc, ts,
            float(actual), float(yhat), float(lo), float(hi),
            float(residual), classify(z_abs),
        ))
    return anomalies


def upsert_anomalies(cur, anomalies):
    if not anomalies:
        return 0
    execute_values(
        cur,
        """INSERT INTO forecast_anomalies
               (detected_at, location, target_window_start,
                actual, yhat, yhat_lower, yhat_upper, residual, severity)
           VALUES %s
           ON CONFLICT (location, target_window_start)
           DO UPDATE SET
               detected_at = EXCLUDED.detected_at,
               actual      = EXCLUDED.actual,
               yhat        = EXCLUDED.yhat,
               yhat_lower  = EXCLUDED.yhat_lower,
               yhat_upper  = EXCLUDED.yhat_upper,
               residual    = EXCLUDED.residual,
               severity    = EXCLUDED.severity""",
        anomalies,
    )
    return len(anomalies)


def main():
    log.info("=== Anomaly detector starting ===")
    conn = psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DB,
        user=PG_USER, password=PG_PASSWORD,
    )
    cur = conn.cursor()

    try:
        anomalies = detect_anomalies(cur)
        n = upsert_anomalies(cur, anomalies)
        conn.commit()

        log.info("Wrote %d rows to forecast_anomalies", n)
        if anomalies:
            buckets = {}
            for row in anomalies:
                buckets[row[-1]] = buckets.get(row[-1], 0) + 1
            for sev in ("severe", "moderate", "mild"):
                if sev in buckets:
                    log.info("  %s: %d", sev, buckets[sev])
        log.info("=== Anomaly detector complete ===")
    except Exception:
        conn.rollback()
        log.exception("Anomaly detector failed")
        sys.exit(1)
    finally:
        cur.close()
        conn.close()


if __name__ == "__main__":
    main()
