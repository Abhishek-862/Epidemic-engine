# Feature 2 — Forecast-Residual Anomaly Detection (POC)

A second batch job that joins Feature 1's forecasts against actual hourly
admissions and writes one row to `forecast_anomalies` for every (location,
hour) where the actual fell outside the 95% confidence band.

See [`design.md`](design.md) for the full design — what it does, why it
matters for our pipeline, and what is missing from this POC for production.

---

## How to run this POC

This POC depends on Feature 1's forecasts being in the database, so run
that first.

From the repository root:

```bash
# Prerequisite — see ../feature1-forecast/README.md for full detail
docker compose -f phase25/docker-compose.yml up -d
pip install -r phase25/requirements.txt
python phase25/seed.py                          # 31 days of admissions + 2 injected anomalies
python phase25/feature1-forecast/forecast.py    # produces admission_forecast rows

# The detector itself
python phase25/feature2-anomaly/anomaly.py
```

Expected log tail (counts will vary slightly with the chosen forecast
backend):

```
INFO Candidate anomalies (outside forecast band): 3
INFO Wrote 3 rows to forecast_anomalies
INFO   severe: 1
INFO   moderate: 1
INFO   mild: 1
INFO === Anomaly detector complete ===
```

The seed script deliberately injects two anomalies in the most recent
hours (a 5× spike in Boston and a near-zero drop in Quincy) so the
detector always has known anomalies to find. Additional mild anomalies
may surface naturally — by definition ~5% of points fall outside a
95% band on noisy synthetic data.

## Verify the output

```bash
docker exec -it phase25-postgres psql -U epidemic -d epidemic
```

```sql
SELECT location, target_window_start, actual, yhat,
       round(residual::numeric, 1) AS residual,
       severity
  FROM forecast_anomalies
ORDER BY severity DESC, target_window_start DESC
LIMIT 10;
```

You should see at minimum the two injected anomalies — Boston with a
large positive residual classified as `severe`, and Quincy with a
negative residual.

## Severity classification

The detector approximates σ from the forecast band width (assuming a
95% interval, `σ ≈ (yhat_upper - yhat_lower) / (2 * 1.96)`) and
classifies anomalies by absolute z-score:

| `|z|` | severity |
|------:|----------|
| < 2σ but outside band | `mild` |
| 2σ ≤ \|z\| < 3σ | `moderate` |
| ≥ 3σ | `severe` |

Hours that fall *inside* the forecast band do not produce a row.

## Idempotency

The detector is stateless and idempotent — it can be re-run for the
same data and will UPSERT the existing row keyed on
`(location, target_window_start)`. This means a CronJob retry after a
partial failure is always safe.

## Tear down

```bash
docker compose -f phase25/docker-compose.yml down -v
```
