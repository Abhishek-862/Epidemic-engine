# Feature 1: Data Freshness Monitor

## What is currently broken or missing

`spark/analytics.py` runs as a Kubernetes Job and appends rows to three PostgreSQL
tables (`event_count_by_location`, `severity_trend`, `event_type_distribution`).
When the job finishes — successfully or not — there is no persistent record of the
outcome. The three analytics tables only contain `computed_at` timestamps on the rows
themselves, but nothing aggregates that into a health signal.

Phase 3's FastAPI service and Grafana dashboard will read from these tables at query
time. If `analytics.py` silently fails (Kafka `consumer_timeout_ms` fires with zero
messages, PostgreSQL is unreachable, pod is OOM-killed), the job exits without
writing new rows. The analytics tables still hold the previous run's data. Phase 3
has no way to distinguish "data from 3 minutes ago" from "data from 14 hours ago
because the job has been crashing all night." The dashboard will display confident-
looking numbers that are actually stale.

## What this feature does

The POC (`poc/health_monitor.py`) is a standalone script that:

1. Queries each of the three analytics tables for `MAX(computed_at)`.
2. Computes the age of each table's data relative to the current UTC time.
3. Classifies each table as `fresh` (< 30 min), `stale` (30 min – 2 hr), or
   `critical` (> 2 hr) / `never-run` (no rows exist yet).
4. Determines an overall pipeline status: `healthy`, `degraded`, or `unhealthy`.
5. Writes a summary row to a `pipeline_health` table with the checked timestamp,
   overall status, and per-table JSON details.
6. Prints a human-readable report to stdout.

Staleness thresholds are configurable via environment variables
(`STALE_AFTER_MINUTES`, `CRITICAL_AFTER_MINUTES`) so they can be tuned to match
how frequently the Kubernetes Job is scheduled.

## How it connects to your existing pipeline

- **Reads from:** `event_count_by_location`, `severity_trend`,
  `event_type_distribution` in the same PostgreSQL instance used by `analytics.py`
  (`k8s/postgres.yaml`, connection config from `spark/analytics.py` env vars).
- **Writes to:** a new `pipeline_health` table in the same PostgreSQL database.
- **Existing components touched:**
  - `analytics.py` — call `health_monitor.write_health_record()` at the end of
    `main()` to record a successful run automatically.
  - `k8s/spark-job.yaml` — add the health monitor as a second container or a
    post-run init step.
- **Phase 3 consumers:** The FastAPI service reads `pipeline_health` on every
  request and attaches a `X-Data-Age` response header; if the status is `unhealthy`,
  the API can return a 503 or include a `stale: true` flag in the JSON body. Grafana
  can display last-updated time from `pipeline_health` on every dashboard panel.

## What would be needed to make this production-ready

1. **Containerize the script** and add it as a Kubernetes Job step in
   `k8s/spark-job.yaml` (runs after the analytics step completes, recording success
   or failure).
2. **Expose an HTTP `/health` endpoint** (a small Flask or FastAPI app) so external
   monitoring tools (Prometheus, OpenShift liveness probes) can poll it without
   needing direct database access.
3. **Wire thresholds as environment variables** injected by the Kubernetes Job
   manifest, so the definition of "stale" can differ between dev and prod without
   code changes.
4. **Add Kafka alerting:** if overall status transitions to `unhealthy`, emit a JSON
   event to a `ds551-s26.team09.alerts` topic so any subscriber (including Phase 3
   alerting) receives the signal immediately.
5. **Prune old `pipeline_health` rows** (e.g., keep only the last 7 days) to prevent
   unbounded table growth; add a scheduled cleanup query to the Job spec.
