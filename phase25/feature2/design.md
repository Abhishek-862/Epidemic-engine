# Feature 2: Idempotent Analytics Writer

## What is currently broken or missing

`spark/analytics.py` writes to three PostgreSQL tables in three separate INSERT
calls at lines 155–183, none of which share a transaction boundary:

```
execute_values(cur, "INSERT INTO event_count_by_location …", …)
execute_values(cur, "INSERT INTO severity_trend …", …)
execute_values(cur, "INSERT INTO event_type_distribution …", …)
conn.commit()
```

There is a single `conn.commit()` at the end, but because the three `execute_values`
calls are not wrapped in an explicit `BEGIN` block the database may auto-commit
individual statements on some drivers or configurations. More importantly, there is
no run tracking: if the Kubernetes Job pod is OOM-killed or receives SIGKILL after
the first INSERT commits but before the third, the analytics tables are left in an
inconsistent state — `event_count_by_location` has new rows for this run,
`severity_trend` and `event_type_distribution` do not.

Kubernetes Jobs retry on pod failure (the default `restartPolicy: OnFailure`). The
retry writes new rows to `event_count_by_location` again, doubling the location
counts while the other two tables remain at the previous run's data. Phase 3
alerting that detects a "severity spike > 2× baseline" will trigger false positives
because the baseline is computed from the doubled `event_count_by_location` rows but
the severity table is from the prior run. No error appears anywhere: all three tables
have valid-looking rows and all queries succeed.

## What this feature does

The POC (`poc/idempotent_writer.py`) wraps the Phase 2 write logic with:

1. **A `job_runs` table** that records each run's `run_id`, `started_at`,
   `completed_at`, `events_processed`, and `status` (`started` | `completed` |
   `failed`). Starting a run immediately inserts a `started` row so crashes are
   visible.

2. **A DELETE-before-INSERT write pattern** keyed on `computed_at`. Before inserting
   any new rows, the writer deletes all existing rows that share the same
   `computed_at` value. This makes every run idempotent: re-running with the same
   time window produces the same table state rather than doubling the row count.

3. **A single atomic transaction** that covers the DELETEs and all three table
   INSERTs plus the `job_runs` status update. If any step fails, the whole
   transaction rolls back — no table is left in a partially-written state.

The POC demonstrates three scenarios: a normal first run, an idempotent re-run that
does not double rows, and a mid-write crash followed by a successful re-run that
leaves tables in the correct final state.

## How it connects to your existing pipeline

- **Reads from:** the same Kafka topics consumed by `analytics.py`
  (`ds551-s26.team09.symptom_reports`, `.clinic_visits`, `.environmental`).
- **Writes to:** the three existing analytics tables in PostgreSQL, plus a new
  `job_runs` table in the same database.
- **Existing components touched:**
  - `spark/analytics.py` — `write_to_postgres()` is replaced by the idempotent
    variant; the Kafka read and pandas analytics steps are unchanged.
  - `spark/schema.sql` — add the `job_runs` table DDL.
  - `k8s/spark-job.yaml` — no changes needed beyond the schema migration.
- **Phase 3 consumers:** alerting and ML anomaly detection can now safely query the
  analytics tables knowing they are either complete (all three tables written for a
  given `computed_at`) or unchanged from the previous successful run.

## What would be needed to make this production-ready

1. **Row-level locking** (`SELECT … FOR UPDATE SKIP LOCKED` on `job_runs`) to
   prevent two Job pods from starting simultaneously and both passing the "no recent
   run" check before either records a `started` row.
2. **Configurable dedup window** as an env var so the guard threshold ("is there
   already a completed run in the last N minutes?") can be adjusted without code
   changes.
3. **TTL cleanup** for `job_runs` — add a DELETE query that removes records older
   than 30 days, run at the end of each successful job, to prevent unbounded growth.
4. **Integration into `analytics.py`** — replace the `write_to_postgres` function
   and add `begin_run` / `finalize_run` calls around it; wire the schema migration
   into `k8s/spark-job.yaml`'s init container.
5. **End-to-end crash test** — deploy to OpenShift, manually SIGKILL the Job pod
   mid-write, verify that `job_runs` shows `status=failed` and the analytics tables
   are unchanged, then confirm the next scheduled run completes cleanly.
