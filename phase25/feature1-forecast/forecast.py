#!/usr/bin/env python3
"""
Phase 2.5 — Feature 1 — 48-hour Admission Forecast

Reads per-location hourly admission history from `hourly_admissions_by_location`,
fits one time-series model per location, and writes a 48-hour forecast (with
95% confidence band) into `admission_forecast`. One row per (forecast run,
location, target hour).

Model selection is automatic with a graceful fallback chain:
    1. Prophet              — preferred; native trend + seasonality + intervals
    2. statsmodels SARIMA   — fallback when Prophet is not installable
    3. Seasonal-naive       — last-resort baseline so the POC always runs

The resulting `model_name` column records which model produced each row.

A row is opened in `forecast_model_runs` at the start of the run (status=running)
and closed at the end (status=success or failed).

Run via: python phase25/feature1-forecast/forecast.py
"""
import logging
import os
import sys
import uuid
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

PG_HOST     = os.environ.get("PG_HOST", "localhost")
PG_PORT     = int(os.environ.get("PG_PORT", "5432"))
PG_DB       = os.environ.get("PG_DB", "epidemic")
PG_USER     = os.environ.get("PG_USER", "epidemic")
PG_PASSWORD = os.environ.get("PG_PASSWORD", "epidemic-pass-team09")

FORECAST_HORIZON_HOURS = int(os.environ.get("FORECAST_HORIZON_HOURS", "48"))
# Anything strictly older than CUTOFF_HOURS_AGO is training data; anything more
# recent is treated as "future" and used by Feature 2 to validate the forecast.
CUTOFF_HOURS_AGO = int(os.environ.get("CUTOFF_HOURS_AGO", "24"))


# ---------------------------------------------------------------------------
# Model backend selection
# ---------------------------------------------------------------------------
def pick_backend() -> str:
    forced = os.environ.get("FORECAST_MODEL", "").lower()
    if forced in ("prophet", "sarima", "naive"):
        return forced
    try:
        import prophet  # noqa: F401
        return "prophet"
    except Exception:
        pass
    try:
        from statsmodels.tsa.statespace.sarimax import SARIMAX  # noqa: F401
        return "sarima"
    except Exception:
        return "naive"


def fit_and_predict(history: pd.DataFrame, horizon: int, backend: str) -> pd.DataFrame:
    """history: DataFrame with columns ['ds', 'y'] sorted by ds.
       Returns DataFrame with columns ['ds', 'yhat', 'yhat_lower', 'yhat_upper']
       for the next `horizon` hours strictly after history['ds'].max()."""
    if backend == "prophet":
        return _fit_prophet(history, horizon)
    if backend == "sarima":
        return _fit_sarima(history, horizon)
    return _fit_naive(history, horizon)


def _fit_prophet(history, horizon):
    from prophet import Prophet
    m = Prophet(
        interval_width=0.95,
        daily_seasonality=True,
        weekly_seasonality=True,
        yearly_seasonality=False,
    )
    # Prophet prefers tz-naive timestamps in UTC
    h = history.copy()
    h["ds"] = pd.to_datetime(h["ds"]).dt.tz_convert("UTC").dt.tz_localize(None)
    m.fit(h)
    future = m.make_future_dataframe(periods=horizon, freq="h", include_history=False)
    fc = m.predict(future)[["ds", "yhat", "yhat_lower", "yhat_upper"]]
    fc["ds"] = pd.to_datetime(fc["ds"]).dt.tz_localize("UTC")
    return fc


def _fit_sarima(history, horizon):
    from statsmodels.tsa.statespace.sarimax import SARIMAX
    h = history.set_index("ds").asfreq("h")["y"].astype(float)
    model = SARIMAX(
        h,
        order=(1, 1, 1),
        seasonal_order=(0, 1, 1, 24),
        enforce_stationarity=False,
        enforce_invertibility=False,
    )
    fit = model.fit(disp=False)
    fc = fit.get_forecast(steps=horizon)
    mean = fc.predicted_mean
    ci = fc.conf_int(alpha=0.05)
    out = pd.DataFrame({
        "ds": mean.index,
        "yhat": mean.values,
        "yhat_lower": ci.iloc[:, 0].values,
        "yhat_upper": ci.iloc[:, 1].values,
    })
    return out


def _fit_naive(history, horizon):
    """Mean and stddev per (hour-of-day, day-of-week), then 95% band = mean ± 1.96σ.
       Always runs, no external solvers."""
    h = history.copy()
    h["dow"] = h["ds"].dt.weekday
    h["hod"] = h["ds"].dt.hour
    stats = h.groupby(["dow", "hod"])["y"].agg(["mean", "std"]).reset_index()
    stats["std"] = stats["std"].fillna(stats["std"].mean()).fillna(1.0)

    last_ds = history["ds"].max()
    future_ds = pd.date_range(start=last_ds + pd.Timedelta(hours=1),
                              periods=horizon, freq="h", tz="UTC")
    future = pd.DataFrame({"ds": future_ds})
    future["dow"] = future["ds"].dt.weekday
    future["hod"] = future["ds"].dt.hour
    merged = future.merge(stats, on=["dow", "hod"], how="left")
    merged["yhat"] = merged["mean"]
    merged["yhat_lower"] = merged["mean"] - 1.96 * merged["std"]
    merged["yhat_upper"] = merged["mean"] + 1.96 * merged["std"]
    return merged[["ds", "yhat", "yhat_lower", "yhat_upper"]]


# ---------------------------------------------------------------------------
# DB helpers
# ---------------------------------------------------------------------------
def connect():
    return psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DB,
        user=PG_USER, password=PG_PASSWORD,
    )


def load_history(cur, cutoff_ts):
    cur.execute(
        """SELECT window_start, location, admission_count
             FROM hourly_admissions_by_location
            WHERE window_start < %s
            ORDER BY location, window_start""",
        (cutoff_ts,),
    )
    rows = cur.fetchall()
    if not rows:
        return pd.DataFrame(columns=["ds", "location", "y"])
    df = pd.DataFrame(rows, columns=["ds", "location", "y"])
    df["ds"] = pd.to_datetime(df["ds"], utc=True)
    df["y"] = df["y"].astype(float)
    return df


def open_run(cur, run_id, model_name):
    cur.execute(
        """INSERT INTO forecast_model_runs
               (run_id, started_at, status, model_name)
           VALUES (%s, %s, 'running', %s)""",
        (str(run_id), datetime.now(timezone.utc), model_name),
    )


def close_run(cur, run_id, status, locations_modeled=None,
              forecast_rows_written=None, error_message=None):
    cur.execute(
        """UPDATE forecast_model_runs
              SET finished_at = %s,
                  status = %s,
                  locations_modeled = %s,
                  forecast_rows_written = %s,
                  error_message = %s
            WHERE run_id = %s""",
        (datetime.now(timezone.utc), status, locations_modeled,
         forecast_rows_written, error_message, str(run_id)),
    )


def write_forecasts(cur, forecast_made_at, model_name, all_rows):
    if not all_rows:
        return 0
    payload = [
        (forecast_made_at, loc, ts, float(yhat), float(lo), float(hi), model_name)
        for (loc, ts, yhat, lo, hi) in all_rows
    ]
    execute_values(
        cur,
        """INSERT INTO admission_forecast
               (forecast_made_at, location, target_window_start,
                yhat, yhat_lower, yhat_upper, model_name)
           VALUES %s
           ON CONFLICT (forecast_made_at, location, target_window_start)
           DO UPDATE SET
               yhat = EXCLUDED.yhat,
               yhat_lower = EXCLUDED.yhat_lower,
               yhat_upper = EXCLUDED.yhat_upper,
               model_name = EXCLUDED.model_name""",
        payload,
    )
    return len(payload)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main():
    backend = pick_backend()
    run_id = uuid.uuid4()
    forecast_made_at = datetime.now(timezone.utc).replace(microsecond=0)
    cutoff_ts = forecast_made_at - timedelta(hours=CUTOFF_HOURS_AGO)

    log.info("=== Forecast run starting ===")
    log.info("run_id=%s  backend=%s  horizon=%dh  cutoff=%s",
             run_id, backend, FORECAST_HORIZON_HOURS, cutoff_ts.isoformat())

    conn = connect()
    cur = conn.cursor()

    try:
        open_run(cur, run_id, backend)
        conn.commit()

        history = load_history(cur, cutoff_ts)
        if history.empty:
            raise RuntimeError("no history rows in hourly_admissions_by_location — "
                               "did you run phase25/seed.py?")

        all_rows = []
        locations = sorted(history["location"].unique())
        for loc in locations:
            ts = history.loc[history["location"] == loc, ["ds", "y"]].sort_values("ds")
            if len(ts) < 48:
                log.warning("Skipping %s: only %d hours of history", loc, len(ts))
                continue
            try:
                fc = fit_and_predict(ts, FORECAST_HORIZON_HOURS, backend)
            except Exception as exc:
                log.warning("Backend %s failed for %s (%s); falling back to naive",
                            backend, loc, exc)
                fc = _fit_naive(ts, FORECAST_HORIZON_HOURS)
            for r in fc.itertuples(index=False):
                all_rows.append((loc, r.ds.to_pydatetime(),
                                 float(r.yhat),
                                 float(r.yhat_lower),
                                 float(r.yhat_upper)))
            log.info("  %-12s -> %d forecast rows  (last actual: %s)",
                     loc, len(fc), ts["ds"].max().isoformat())

        # Clip negatives — admission counts can't be < 0
        all_rows = [(l, t, max(0.0, y), max(0.0, lo), max(0.0, hi))
                    for (l, t, y, lo, hi) in all_rows]

        n_rows = write_forecasts(cur, forecast_made_at, backend, all_rows)
        close_run(cur, run_id, "success",
                  locations_modeled=len(locations),
                  forecast_rows_written=n_rows)
        conn.commit()
        log.info("Wrote %d rows to admission_forecast across %d locations",
                 n_rows, len(locations))
        log.info("=== Forecast run complete ===")
    except Exception as exc:
        conn.rollback()
        try:
            close_run(cur, run_id, "failed", error_message=str(exc)[:1000])
            conn.commit()
        except Exception:
            pass
        log.exception("Forecast run failed")
        sys.exit(1)
    finally:
        cur.close()
        conn.close()


if __name__ == "__main__":
    main()
