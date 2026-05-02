-- Phase 2.5 — Forecast + Forecast-Residual Anomaly Detection (Team 09)
--
-- New tables added on top of the Phase 2 schema (spark/schema.sql).
-- Run once against the same `epidemic` database before the first POC run:
--
--   psql -h <host> -U epidemic -d epidemic -f phase25/schema.sql
--
-- The POC's seed.py applies these CREATE TABLE statements on startup,
-- so manual execution is only needed for non-POC environments.

-- ---------------------------------------------------------------------------
-- Source-of-truth aggregate for forecasting.
-- One row per (event-time hour, location). Filled by seed.py (POC) or by
-- an upstream rollup job in production.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS hourly_admissions_by_location (
    window_start    TIMESTAMPTZ NOT NULL,
    location        TEXT        NOT NULL,
    admission_count BIGINT      NOT NULL,
    PRIMARY KEY (window_start, location)
);

-- ---------------------------------------------------------------------------
-- Feature 1 output: per-(location, target hour) forecast rows.
-- forecast_made_at groups all rows produced by one forecast run.
-- target_window_start is the hour being predicted.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS admission_forecast (
    forecast_made_at    TIMESTAMPTZ NOT NULL,
    location            TEXT        NOT NULL,
    target_window_start TIMESTAMPTZ NOT NULL,
    yhat                DOUBLE PRECISION NOT NULL,
    yhat_lower          DOUBLE PRECISION NOT NULL,
    yhat_upper          DOUBLE PRECISION NOT NULL,
    model_name          TEXT        NOT NULL,
    PRIMARY KEY (forecast_made_at, location, target_window_start)
);

CREATE INDEX IF NOT EXISTS idx_admission_forecast_target
    ON admission_forecast (location, target_window_start);

-- ---------------------------------------------------------------------------
-- Feature 1 ops table: one row per forecaster invocation.
-- Lets Phase 3 surface "forecasts as of N minutes ago" and lets ops detect
-- silent forecaster failures (no recent successful row).
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS forecast_model_runs (
    run_id                UUID        PRIMARY KEY,
    started_at            TIMESTAMPTZ NOT NULL,
    finished_at           TIMESTAMPTZ,
    status                TEXT        NOT NULL,  -- running | success | failed
    model_name            TEXT        NOT NULL,
    locations_modeled     INTEGER,
    forecast_rows_written INTEGER,
    error_message         TEXT
);

-- ---------------------------------------------------------------------------
-- Feature 2 output: anomalies detected by comparing actuals against the
-- most recent forecast band for the same hour. A row is written ONLY when
-- actual falls outside [yhat_lower, yhat_upper].
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS forecast_anomalies (
    detected_at         TIMESTAMPTZ NOT NULL,
    location            TEXT        NOT NULL,
    target_window_start TIMESTAMPTZ NOT NULL,
    actual              DOUBLE PRECISION NOT NULL,
    yhat                DOUBLE PRECISION NOT NULL,
    yhat_lower          DOUBLE PRECISION NOT NULL,
    yhat_upper          DOUBLE PRECISION NOT NULL,
    residual            DOUBLE PRECISION NOT NULL,
    severity            TEXT        NOT NULL,  -- mild | moderate | severe
    PRIMARY KEY (location, target_window_start)
);
