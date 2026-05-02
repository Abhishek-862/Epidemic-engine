# Feature 2 — Forecast-Residual Anomaly Detection

**Team 09 · Phase 2.5**

---

## What it does

After every hour of new actual data is rolled up, this job asks a single
question for each (location, hour) pair: *did the actual admission
count fall outside the confidence band that Feature 1 predicted for
this hour?* If yes, it writes one row to a new PostgreSQL table
`forecast_anomalies`, classified as `mild`, `moderate`, or `severe`
based on how many sigma the actual sits outside the band. Those rows
are surfaced in the Phase 3 Grafana dashboard as red annotations on
the "predicted vs actual" panel and exposed via a new FastAPI endpoint
`GET /anomalies?location=&since=`.

The detector is *forecast-aware*. It does not compare current activity
to a fixed multiplier of a recent baseline; it compares current
activity to what a model that has already learned this location's
hourly, daily, and weekly seasonality *expected* to see. That is a
strictly stronger signal: a Saturday-night admission spike that would
trip a `2× baseline` threshold gets correctly absorbed as normal
weekend behavior, while a quiet but unusual Tuesday-morning lull that
the threshold rule would never catch gets flagged.

In one sentence: it is the consumer that gives Feature 1's forecasts
operational meaning.

---

## Why it matters for our specific system

The architecture document outlines a planned Phase 3 alerter that
fires when "rolling event counts spike >2× baseline in a 5-minute
window," implemented in Spark Structured Streaming. That rule has
three known weaknesses for our specific event stream:

1. **It does not understand seasonality.** The synthetic event
   generator produces events at a roughly steady rate, but in
   production any real epidemiological feed has strong hourly,
   daily, and day-of-week patterns. A `2× baseline` threshold either
   alerts constantly during predictable rush periods or sets the
   threshold so high that it misses everything except disasters.
2. **It is per-window, not per-location.** Our Phase 1 pipeline
   routes events into typed topics but preserves `location` for
   downstream analytics. The threshold rule, as described, ignores
   location entirely, so a 3× spike in Quincy that gets averaged
   against four other quiet cities never fires.
3. **It only catches positive spikes.** Anomalies in epidemic data
   are not always upward — an unusual *drop* in admissions can
   indicate an upstream failure (Kafka outage, hospital reporting
   system down) that operators care about. Threshold-on-volume
   cannot see this.

Our existing analytics tables — `event_count_by_location`,
`severity_trend`, `event_type_distribution` — are all retrospective
and are queried directly by the Phase 3 dashboard. None of them
produce a *signal* an operator can subscribe to. Today, an operator
sees an anomaly only by looking at the dashboard at the right moment
and noticing the chart shape. Feature 2 turns that into a row in a
table and a dot on a panel.

The detector reuses every piece of existing infrastructure:

- It reads `admission_forecast` (produced by Feature 1) and
  `hourly_admissions_by_location` (the same source-of-truth aggregate
  the forecaster trains on).
- It writes to PostgreSQL using the same `postgres-secret` and
  `postgres-service` that Phase 2 uses.
- It runs as a Kubernetes `CronJob`, matching the deployment pattern
  established by `k8s/spark-job.yaml` and Feature 1.

By riding on Feature 1's confidence intervals, this detector does not
need a separate trained model and does not need its own threshold
hyperparameter — Prophet's `yhat_lower / yhat_upper` already encode the
model's per-location uncertainty.

---

## How it fits into the pipeline

```
                                                            │
                 Phase 2.5 — Feature 1                      │
                 ───────────────────────                    │
                                                            ▼
                                            admission_forecast
                                            hourly_admissions_by_location
                                                            │
                                                ┌───────────┴───────────┐
                                                ▼                       ▼
                                      (read latest forecast)  (read recent actuals)
                                                │                       │
                                                └──────────┬────────────┘
                                                           ▼
                                phase25/feature2-anomaly/anomaly.py
                                       (K8s CronJob, hourly,
                                        runAfter: forecast)
                                                           │
                                                           ▼
                                              forecast_anomalies
                                                           │
─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─┼ ─ ─ ─ ─ ─
                 Phase 3                                   │
                 ─────────                                 │
                                                           ▼
                                       FastAPI  GET /anomalies?...
                                       Grafana  red annotations on
                                                "Predicted vs Actual"
```

The detector is intentionally **stateless and idempotent**. Every run:

1. Reads the most recent forecast row per `(location, target_window_start)`
   from `admission_forecast`.
2. Reads the matching actual row from `hourly_admissions_by_location`
   (only hours where the actual now exists).
3. Computes `residual = actual - yhat` and decides whether the actual
   sits outside `[yhat_lower, yhat_upper]`.
4. If outside, classifies severity by sigma distance:
   - `mild` — outside the band but within 2σ of `yhat`
   - `moderate` — between 2σ and 3σ
   - `severe` — beyond 3σ
   (σ approximated from the band width: `(yhat_upper - yhat_lower) / 2 / 1.96`
   for a Prophet 95% interval.)
5. Upserts the result into `forecast_anomalies` keyed on
   `(location, target_window_start)` so re-running the job for the
   same hour is a no-op.

A single new table is added (defined in `phase25/schema.sql`):

| Table | Purpose |
|-------|---------|
| `forecast_anomalies` | One row per detected anomaly, keyed on `(location, target_window_start)`. Carries `actual`, `yhat`, `yhat_lower`, `yhat_upper`, `residual`, `severity`. Hours that fall *inside* the forecast band do not produce a row. |

The CronJob is scheduled to run a few minutes after Feature 1's
forecast CronJob so a freshly produced forecast can be evaluated
against the just-completed hour's actual.

---

## How the POC works (end-to-end)

The POC lives in `phase25/feature2-anomaly/`. It depends only on the
artifacts produced by Feature 1's POC, so the runbook is:

1. Run Feature 1's POC end-to-end (sets up Postgres, seeds 30 days of
   history, fits the model, writes forecasts).
2. `python phase25/feature2-anomaly/anomaly.py` connects to the same
   Postgres, joins `admission_forecast` against
   `hourly_admissions_by_location` for hours that already have an
   actual, applies the band check, and writes any anomaly rows.
3. The README ships a small "inject an anomaly" helper that
   over-writes one location's most recent actual with a deliberately
   anomalous count, so the demo always has at least one row in
   `forecast_anomalies` regardless of how the synthetic data fell.
4. `psql` queries in the README confirm anomalies were written and
   show the residual classification breakdown.

The detector itself is ~50 lines of code: read, join, classify, upsert.
It has no model of its own and no tuning surface beyond the σ
thresholds for severity classification.

---

## What is missing from the POC to make it production-ready

These are the honest gaps. Some of them are inherited from Feature 1
(if the upstream forecast is bad, residual-based detection cannot fix
that); others are specific to the detector itself.

### Detection-quality gaps

- **Single-feature signal.** The POC only looks at admission count.
  Production should also evaluate residuals on `severity` distribution
  (the share of `severe` admissions in an hour) and on the upstream
  `symptom_report` / `clinic_visit` counts. A spread of moderately
  unusual signals is itself a stronger anomaly than any one extreme
  signal.
- **No deduplication / alert grouping.** A real outbreak produces an
  anomaly in every hour for hours or days. The POC writes one row per
  hour, which would fire one alert per hour to whatever Phase 3
  alerting hooks into this table. Production needs to group
  consecutive anomalous hours per location into a single "incident"
  and alert once per incident with periodic updates.
- **Severity thresholds are picked, not calibrated.** The 2σ / 3σ
  cutoffs are reasonable defaults but were not validated against
  historical data. Production needs to pick thresholds empirically
  against a labeled set of "real anomalies" so the precision /
  recall trade-off is explicit, not implicit.
- **No feedback loop.** When an operator looks at an anomaly and
  decides it was a false positive, there is no way to record that.
  Production should add a `feedback` column or a sibling
  `anomaly_feedback` table, and use it to retune thresholds and to
  detect when the upstream model is systematically miscalibrated for
  a particular location.
- **Confidence intervals are trusted blindly.** The POC treats
  Prophet's 95% band as ground truth. As called out in Feature 1,
  these intervals need conformal recalibration in production before
  the detector relies on them.

### Coverage / robustness gaps

- **No detection for missing actuals.** If `hourly_admissions_by_location`
  has no row for a recent hour, the detector simply produces no
  anomaly for that hour — which is the worst possible outcome,
  because a missing row often means an upstream failure (Kafka
  outage, rollup job crashed). Production should treat "expected hour
  is missing" as its own anomaly type.
- **No baseline period handling.** Feature 1 cannot produce useful
  forecasts for a location's first ~7 days. The detector should
  explicitly suppress alerts for any (location, hour) where the
  forecast is flagged as low-confidence, instead of silently emitting
  noisy results.
- **No suppression for known events.** Real operators want to mute
  alerts during planned events (a known surge, a holiday, a drill).
  The POC has no concept of suppression windows.
- **Single-location anomalies only.** The POC checks each
  (location, hour) cell independently. Production should also check
  *spatial* anomalies — e.g. five cities simultaneously sitting at
  the upper edge of their forecast bands, none individually triggering,
  but together a coherent regional signal.

### Engineering gaps

- **No alert routing.** `forecast_anomalies` is currently a passive
  table that the dashboard reads. Production needs a publisher that
  takes new rows and emits alerts to Slack / PagerDuty / a Kafka
  alerts topic. The POC stops at "the row exists in Postgres."
- **No transactional guarantees.** The POC upserts rows one at a
  time without wrapping the run in a transaction. A crash mid-write
  leaves a partially-updated table. Production should write all
  anomalies for a run in one transaction so retries are clean.
- **No run tracking.** Unlike Feature 1, this POC does not have a
  `runs` table. Production should add one to enable freshness
  monitoring (was the last detector run successful and recent?)
  and to support replay (re-run the detector for a historical
  window after fixing a bug).
- **Source data dependency is implicit.** The detector silently
  assumes that `hourly_admissions_by_location` is up-to-date when
  it runs. Production should check the source-data freshness
  explicitly and either wait or refuse to run if it is stale,
  rather than silently producing stale anomalies.
- **No tests.** No unit tests for the band-check logic, the σ
  estimation, or the severity classification. The POC verifies
  behavior by injecting a known anomaly into the seeded data; that
  is sufficient for a prototype, not for production.

### Phase-3-integration gaps

- **REST endpoint shape.** `GET /anomalies?location=&since=` is
  proposed but not specified. Production should pin pagination,
  default time-window, sort order, and decide whether the endpoint
  returns raw rows or grouped incidents.
- **Grafana annotation cardinality.** Annotating every anomaly hour
  on the chart works for the demo dataset but will visually overload
  the panel during a real outbreak. Production should annotate
  *incidents* (after grouping is implemented) rather than every hour.

---

## Open questions deferred for production design review

- Should the detector also flag *positive* deviations (admissions
  unusually low) with the same severity scale, or treat them as a
  separate "data-pipeline-health" anomaly type? The POC treats both
  symmetrically; operators may want them separated.
- Should the detector wait until N hours of actuals are available
  before firing (to debounce single-hour noise), or fire immediately
  with `severity=mild` and upgrade as more hours confirm? The POC
  fires immediately; production should A/B test against operator
  preference.
- What is the right relationship between this table and the
  `forecast_model_runs` table from Feature 1? An anomaly row tied to
  the run that produced the forecast it was checked against would
  enable rollback ("the model from run X had bad calibration; ignore
  all anomalies derived from it"). The POC does not carry this link.
