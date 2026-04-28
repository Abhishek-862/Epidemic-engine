# Phase 2.5 — Feature Extension

## Features

### Feature 1: Data Freshness Monitor

Our Phase 2 analytics job (`spark/analytics.py`) runs as a Kubernetes Job and writes
results to three PostgreSQL tables, but nothing records whether the job succeeded or
how old the data is. Phase 3 — the FastAPI REST endpoint and Grafana dashboard — both
read directly from those tables. If analytics.py silently fails (Kafka timeout, OOM
kill, DB connection error), Phase 3 continues serving stale data with no warning to
the consumer. We chose this over a generic logging solution because it is
table-specific and gives Phase 3 a machine-readable signal it can act on at query
time (e.g., attach a "data as of N minutes ago" header or suppress results entirely
when a table is marked critical).

### Feature 2: Idempotent Analytics Writer

`analytics.py` writes to `event_count_by_location`, `severity_trend`, and
`event_type_distribution` via three separate INSERT calls with no deduplication and
no shared transaction boundary. Kubernetes Jobs retry on pod failure. If the job
crashes after writing the first table but before the second, a retry will
double-count the first table while leaving the second incomplete. Phase 3 alerting
(spike detection comparing rolling counts to a baseline) and any ML feature that
queries these tables will produce wrong results from the doubled rows — with no
indication anything is wrong. We chose a DELETE-before-INSERT + `job_runs` tracking
pattern over an upsert approach because it works with the existing append-only schema
(no unique key to upsert on) and makes cross-table atomicity explicit.
