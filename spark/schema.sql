-- Phase 2 — Epidemic Engine PostgreSQL Schema (Team 09)
--
-- Run this once against the PostgreSQL database before the first Job execution.
-- The Kubernetes Job (k8s/spark-job.yaml) applies this schema automatically
-- at startup, so manual execution is only needed for local testing.
--
--   psql -h <host> -U epidemic -d epidemic -f schema.sql

-- ---------------------------------------------------------------------------
-- Analytic 1: Event Count by Location
-- One row per (run, location). computed_at is when the analytics job ran.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS event_count_by_location (
    computed_at   TIMESTAMPTZ NOT NULL,
    location      TEXT        NOT NULL,
    event_count   BIGINT      NOT NULL
);

-- ---------------------------------------------------------------------------
-- Analytic 2: Severity Trend Over Time
-- One row per (run, 1-hour window, severity, event_type).
-- window_start / window_end are the bounds of the 1-hour tumbling window.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS severity_trend (
    computed_at   TIMESTAMPTZ NOT NULL,
    window_start  TIMESTAMPTZ NOT NULL,
    window_end    TIMESTAMPTZ NOT NULL,
    severity      TEXT,
    event_type    TEXT        NOT NULL,
    event_count   BIGINT      NOT NULL
);

-- ---------------------------------------------------------------------------
-- Analytic 3: Event Type Distribution
-- One row per (run, event_type). percentage sums to 100 within a run.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS event_type_distribution (
    computed_at   TIMESTAMPTZ  NOT NULL,
    event_type    TEXT         NOT NULL,
    event_count   BIGINT       NOT NULL,
    percentage    NUMERIC(5,2) NOT NULL
);

-- ---------------------------------------------------------------------------
-- Analytic 4: Vaccination Coverage (Change Order CO-2026-01)
-- One row per (run, region, vaccine_type, dose_number).
-- Counts how many vaccination_record events were administered per region,
-- broken down by vaccine type and dose number.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS vaccination_coverage (
    computed_at   TIMESTAMPTZ NOT NULL,
    region        TEXT        NOT NULL,
    vaccine_type  TEXT        NOT NULL,
    dose_number   INTEGER     NOT NULL,
    record_count  BIGINT      NOT NULL
);
