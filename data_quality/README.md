# Data quality monitor (Phase 3 · Category D)

`monitor.py` runs read-only checks on the analytics tables populated by the
Phase 2 Spark job (including `vaccination_coverage` from Change Order
CO-2026-01).

## Run locally (SQLite demo — no cluster)

From the repository root:

```bash
python3 data_quality/monitor.py
```

Exit code `0` means all checks passed; `1` means at least one failed.

## Run against PostgreSQL (OpenShift or local)

Set `PG_HOST` (and credentials if needed). Example for a port-forwarded DB:

```bash
export PG_HOST=127.0.0.1 PG_PORT=5432 PG_USER=epidemic PG_PASSWORD=… PG_DB=epidemic
python3 data_quality/monitor.py
```

Paste the terminal output into Gradescope **Q6** as evidence of data quality
monitoring.

## Tunables (environment)

| Variable | Default | Meaning |
|----------|---------|---------|
| `STALE_AFTER_MINUTES` | `120` | `computed_at` must be newer than this |
| `MIN_LOCATIONS` | `3` | Minimum distinct locations in latest run |
| `MAX_DOSE_NUMBER` | `4` | Upper bound for `dose_number` in vaccination rows |
| `PCT_SUM_TOLERANCE` | `1.0` | Allowed deviation from 100% on event-type percentages |
