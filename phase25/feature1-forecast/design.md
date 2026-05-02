# Feature 1 — 48-Hour Admission Forecast

**Team 09 · Phase 2.5**

---

## What it does

A scheduled job that trains a per-location time-series model on the
historical hourly hospital-admission count for each city, then emits a
48-hour forecast — one prediction per hour, per location, with an upper
and lower confidence bound. Forecasts are written to a new PostgreSQL
table `admission_forecast` and surfaced as a "predicted vs actual" overlay
panel in the Phase 3 Grafana dashboard plus a new REST endpoint
`GET /forecast/{location}` on the FastAPI service.

In one sentence: it turns the dashboard from a record of what already
happened into a short-horizon outlook of what is about to happen.

The model is **Prophet** (additive trend + multiple seasonalities + native
prediction intervals), with **statsmodels SARIMA** as a fallback when
Prophet is not installable in a particular runtime. Both models produce
the same `(yhat, yhat_lower, yhat_upper)` triple, so downstream code is
indifferent to which one ran.

---

## Why it matters for our specific system

Our Phase 2 batch analytics job (`spark/analytics.py`) writes three tables
to PostgreSQL:

- `event_count_by_location` — per-run snapshot of total events per city
- `severity_trend` — per-run rollup of events into 1-hour windows broken
  down by `severity` and `event_type`
- `event_type_distribution` — per-run percentage breakdown of the three
  event types

**Every one of these is retrospective.** The Phase 3 Grafana dashboard
and FastAPI endpoints read straight from those tables, so the entire
operator-facing surface of the system is a record of *what already
happened*. There is currently no signal anywhere in the pipeline that
helps an operator answer "is the next 48 hours going to be worse than
the last 48?" — which is the single most important question for an
epidemic-monitoring system.

The architecture document calls out a planned Phase 3 alerter that fires
when rolling event counts exceed `2× baseline` in a 5-minute window. A
fixed multiplier of a recent baseline cannot distinguish "Tuesday
morning is always quieter than Monday morning" from "something is
genuinely wrong." A model that has learned the historical hourly /
daily / weekly seasonality for each location *can*, and it does so
without any threshold tuning by hand.

The forecast also enables Feature 2 (Forecast-Residual Anomaly
Detection) — the anomaly detector flags hours where actual admissions
fall outside the forecast's confidence band, which is a strictly
stronger signal than `actual > 2 × baseline`.

**Concrete pipeline references:**

- Source data flows from `ds551-s26.team09.hospital_admissions` (Kafka
  topic produced by the `route-and-enrich` Tekton task in Phase 1)
- Historical hourly counts live in (or are derived from) the existing
  `severity_trend` table filtered to `event_type = 'hospital_admission'`
- The forecaster reuses the same PostgreSQL deployment defined in
  `k8s/postgres.yaml` and the same secret (`postgres-secret`) used by
  the Phase 2 job
- Output flows back to PostgreSQL → Phase 3 FastAPI → Phase 3 Grafana,
  matching the existing data-flow direction

---

## How it fits into the pipeline

```
                 Phase 1                           Phase 2
                 ─────────                         ────────
event-generator ─► raw topic ─► validate ─► validated ─► route-and-enrich
                                                            │
                                                            ▼
                                  ┌──── ds551-s26.team09.symptom_reports
                                  ├──── ds551-s26.team09.clinic_visits
                                  └──── ds551-s26.team09.hospital_admissions
                                                            │
                                                            ▼
                                            spark/analytics.py (K8s Job)
                                                            │
                                                            ▼
                                            event_count_by_location
                                            severity_trend
                                            event_type_distribution
                                                            │
─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ┼ ─ ─ ─ ─ ─
                 Phase 2.5 (this feature)                   │
                 ─────────                                  │
                                                            ▼
                                hourly_admissions_by_location  (rollup view)
                                                            │
                                                            ▼
                                phase25/feature1-forecast/forecast.py
                                       (K8s CronJob, hourly)
                                                            │
                                              ┌─────────────┴──────────────┐
                                              ▼                            ▼
                                      admission_forecast            forecast_model_runs
                                                            │
─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ┼ ─ ─ ─ ─ ─
                 Phase 3                                    │
                 ─────────                                  │
                                                            ▼
                                       FastAPI  GET /forecast/{location}
                                       Grafana  "Predicted vs Actual" panel
```

The forecaster runs as a Kubernetes `CronJob` scheduled hourly. It is
intentionally a separate workload from `spark/analytics.py` rather than
an extension of it for three reasons:

1. **Different cadence.** The Phase 2 job is run on demand to produce a
   batch snapshot. Forecasts need a fixed hourly cadence so downstream
   consumers can reason about freshness.
2. **Different failure domain.** A model-fitting bug should not be able
   to break the existing aggregations.
3. **Different resource profile.** Prophet pulls in cmdstanpy and a
   compiled Stan binary; isolating it in its own image keeps the Phase 2
   container small.

Three new database objects (defined in `phase25/schema.sql`):

| Table | Purpose |
|-------|---------|
| `hourly_admissions_by_location` | Source-of-truth aggregate the model trains on — one row per (event-time hour, location). Derived from the typed Kafka topics or from the existing `severity_trend` table filtered to `event_type = 'hospital_admission'`. |
| `admission_forecast` | One row per (forecast run, location, target hour). Carries `yhat`, `yhat_lower`, `yhat_upper`, and `model_name`. |
| `forecast_model_runs` | One row per CronJob invocation. Tracks `started_at`, `finished_at`, `status`, `model_name`, `forecast_rows_written`. Lets Phase 3 surface "forecasts as of N minutes ago" and lets ops detect silent forecaster failures. |

---

## How the POC works (end-to-end)

The POC lives in `phase25/feature1-forecast/`. It is runnable on any
laptop with Docker — no OpenShift required.

1. `docker compose up postgres -d` brings up PostgreSQL with the
   existing Phase 2 schema plus the three new tables defined in
   `phase25/schema.sql`.
2. `python phase25/seed.py` generates 30 days of synthetic hourly
   admission data per location with realistic daily and weekly
   seasonality plus a small random-walk drift, then writes it into
   `hourly_admissions_by_location`. (This stands in for the production
   rollup that would feed the model in OpenShift.)
3. `python phase25/feature1-forecast/forecast.py` connects to Postgres,
   loads the per-location time series, fits one model per location,
   produces a 48-hour forecast, and writes the predictions to
   `admission_forecast`. A `forecast_model_runs` row is opened at the
   start of the run and closed (with status `success` or `failed`) at
   the end.
4. The README shows `psql` queries to confirm forecast rows exist for
   every location and to spot-check the predicted band against the
   recent actuals.

The POC code uses Prophet by default and falls back to statsmodels
SARIMA when Prophet is not importable, so "does it run?" succeeds in
both environments.

---

## What is missing from the POC to make it production-ready

These are the honest gaps. The POC is a prototype, not a production
forecaster.

### Modeling gaps

- **No model evaluation.** The POC trains on all available history and
  emits forecasts. Production needs a held-out backtest that computes
  MAPE / RMSE / interval-coverage per location every retrain so we
  know whether the model is actually any good. Without this we cannot
  defend the choice between Prophet and SARIMA, or detect when a model
  has silently degraded.
- **Cold-start locations.** A new city with < 7 days of history will
  produce a low-quality forecast. Production needs either a global
  hierarchical model (one model that pools across locations and
  borrows strength for new ones) or an explicit "insufficient history"
  flag that suppresses the forecast for that location until a
  threshold is met.
- **Single covariate.** The POC fits on raw admission counts only.
  Production should incorporate `severity` distribution from
  `severity_trend` and the upstream `symptom_report` and `clinic_visit`
  topic counts as leading indicators — these are typically what give
  short-horizon admission forecasts their lift.
- **No holiday / known-event handling.** Prophet supports holiday
  regressors out of the box; the POC does not configure them.
- **Confidence-interval calibration.** The POC trusts the model's
  built-in `yhat_lower / yhat_upper`. Production should empirically
  validate that the 80% interval actually contains 80% of held-out
  actuals; if not, the intervals need conformal recalibration before
  Feature 2 uses them as anomaly thresholds.

### Engineering gaps

- **Models are retrained from scratch every run.** With ~30 days of
  history per location the POC is fast enough, but at production
  history lengths and location counts this becomes wasteful. A
  production deploy should persist trained models (S3 or a model
  registry) and only retrain on a defined cadence (e.g. daily) or
  on a drift signal.
- **No model versioning or rollback.** `forecast_model_runs` records
  which `model_name` ran, but does not version the trained artifact.
  Rolling back a regression requires being able to redeploy a previous
  model's forecasts; the POC cannot.
- **Writes are not transactional across tables.** The POC inserts into
  `admission_forecast` and updates `forecast_model_runs` in separate
  statements. A crash in between leaves the state of the run row
  inconsistent with the data. Production should wrap both in a single
  transaction.
- **No idempotency on retries.** A `CronJob` retry that runs after a
  partial write will produce duplicate `(forecast_made_at, location,
  target_window_start)` rows. The POC declares a primary key that
  catches this at the DB level but does not handle the retry cleanly.
  Production should adopt a `DELETE-by-run-id-then-INSERT` pattern
  inside one transaction, mirroring the friend's Feature-2 proposal
  for the Phase 2 writer.
- **Source data is the POC seed script.** Production needs a real
  hourly rollup job that derives `hourly_admissions_by_location` from
  the Kafka topics or from `severity_trend`. That job has its own
  freshness, ordering, and late-arrival semantics that the POC sidesteps.
- **No model monitoring or alerting.** Production needs a separate
  signal that fires when forecast accuracy collapses or when the
  CronJob has not produced a `success` row in the last hour. The POC
  has the `forecast_model_runs` table but no consumer of it.
- **No tests.** The POC has no unit tests for the data shaping, the
  model wrapper, or the database writer. Production code in this
  directory should at least cover the time-series shaping (the most
  bug-prone part) and a smoke test that asserts the writer obeys the
  primary-key constraint.

### Operational gaps

- **Resource limits are guessed, not measured.** The CronJob spec
  requests modest CPU/memory; production should profile a fit on real
  history lengths and adjust.
- **No secret rotation or least-privilege role.** The forecaster
  reuses the existing `postgres-secret`, which has full read/write on
  every analytics table. Production should issue a dedicated role
  with `INSERT` on the three new tables and `SELECT` on the source
  aggregate.
- **No data-retention policy.** `admission_forecast` grows by ~120
  rows × N locations per day forever. Production needs a partitioning
  or rolling-deletion plan.

---

## Open questions deferred for production design review

- Should the forecaster operate on `severity_trend` directly or should
  there be a dedicated hourly rollup table? The POC chooses the latter
  for clarity but the former saves a write.
- Should Feature 2 read forecasts from `admission_forecast` directly,
  or should there be a separate "current forecast" view that always
  returns the latest run? The POC takes the simpler path; production
  should benchmark before committing.
- What is the right forecast horizon? The architecture document
  suggested 48 hours. For an epidemic-monitoring use case 7–14 days
  may be more useful for capacity planning. Decide before training
  serious models.
