# Phase 2 — Analytics (Team 09)

## Overview

Phase 2 adds a batch analytics layer on top of the Phase 1 pipeline. A
Kubernetes Job (``apache/spark:3.5.0``) uses **PySpark** in ``local[*]`` mode,
reads enriched events from **four** typed Kafka topics (including
``vaccination_records`` per Change Order CO-2026-01), runs four aggregations,
and writes results to **PostgreSQL**.

```
ds551-s26.team09.symptom_reports      ─┐
ds551-s26.team09.clinic_visits        ─┼─► [Kubernetes Job: PySpark batch] ─► PostgreSQL
ds551-s26.team09.hospital_admissions  ─┤
ds551-s26.team09.vaccination_records  ─┘
```

---

## Analytics Implemented

### 1. Event Count by Location (`event_count_by_location`)
Groups all events by the `location` field and counts them. Identifies
geographic hotspots — cities reporting the most events signal regions with
elevated epidemic activity.

### 2. Severity Trend Over Time (`severity_trend`)
Aggregates events in 1-hour tumbling windows, grouped by `severity` and
`event_type`. Detects whether conditions are escalating — a rise in `severe`
`hospital_admission` events in recent windows indicates a worsening outbreak.

### 3. Event Type Distribution (`event_type_distribution`)
Counts events per `event_type` and computes each type's percentage of the
total. Monitors epidemic progression — a shift from `symptom_report` toward
`hospital_admission` indicates increasing severity across the population.

### 4. Vaccination Coverage (`vaccination_coverage`) — CO-2026-01
Reads ``vaccination_records`` (different JSON schema: ``region``,
``vaccine_type``, ``dose_number``) and aggregates coverage for dashboards and
data-quality checks.

---

## File Structure

```
spark/
├── analytics.py        — PySpark batch job (also mirrored inline in k8s/spark-job.yaml)
├── produce_events.py   — seeds typed topics when raw topics are empty
├── schema.sql          — PostgreSQL DDL (analytics tables + vaccination_coverage)
└── README.md           — this file

k8s/
├── postgres.yaml       — PostgreSQL Deployment + Service + Secret + PVC
└── spark-job.yaml      — Kubernetes Job (Spark image + inline Python)
```

---

## Design Decisions

**PySpark in the Spark container image**
The cluster Job uses ``apache/spark:3.5.0``, which bundles the JVM and PySpark.
Ingestion from Kafka uses ``kafka-python-ng`` inside the same pod so no
separate Spark–Kafka connector assembly is required for this batch window.

**Batch, not Structured Streaming**
We read a fixed batch (up to 500 events per topic) rather than using Spark
Structured Streaming. The Streaming approach requires a separate
`spark-sql-kafka` connector JAR and significant additional memory. Batch mode
with `kafka-python-ng` for ingestion is self-contained, fits within namespace
resource quota, and is sufficient for analytics over a fixed event window.

**Plain PostgreSQL (not TimescaleDB)**
The `timescale/timescaledb` Docker image could not be pulled from the cluster.
Plain `postgres:15` (Docker Hub) works reliably — same registry used in Phase
1 for `python:3.11-slim`. The analytics tables use standard PostgreSQL with
`TIMESTAMPTZ` columns; time-range queries work correctly without the
TimescaleDB extension.

**PVC for PostgreSQL storage**
PostgreSQL uses a 1Gi PersistentVolumeClaim so analytics results persist on
the cluster for TA verification. The PVC required freeing the namespace's
2/2 PVC limit by scaling down the `mysql` StatefulSet (from a previous
assignment) to 0 replicas.

---

## Deploy Commands

### Prerequisites — check resource quota and free PVC slot if needed

```bash
oc get quota
oc get pvc
```

If PVCs are at the limit (2/2), scale down old deployments:

```bash
oc scale statefulset mysql --replicas=0 -n ds551-2026-spring-819f1f
oc delete pvc mysql-data-pvc -n ds551-2026-spring-819f1f
```

### Step 1 — Deploy PostgreSQL

```bash
oc apply -f k8s/postgres.yaml -n ds551-2026-spring-819f1f
```

Wait for the pod to be ready (takes ~30 seconds):

```bash
oc get pods -l app=postgres -w -n ds551-2026-spring-819f1f
```

### Step 2 — Seed typed topics (if solution.raw is empty)

If the instructor's event generator is paused or messages have expired
(7-day Kafka retention), the typed topics will be empty. Seed them using
a temporary pod:

```bash
oc run event-producer --image=python:3.11-slim --restart=Never -- sleep 300
oc exec event-producer -- pip install kafka-python-ng --target=/tmp/pkgs -q
oc cp spark/produce_events.py event-producer:/tmp/produce_events.py
oc exec event-producer -- sh -c 'PYTHONPATH=/tmp/pkgs python3 /tmp/produce_events.py'
oc delete pod event-producer
```

This sends 150 enriched events (50 per type) across 5 locations with
timestamps spread over 6 hours.

### Step 3 — Run the analytics job

```bash
oc apply -f k8s/spark-job.yaml -n ds551-2026-spring-819f1f
```

### Step 4 — Watch the logs

```bash
oc logs -l job-name=epidemic-analytics-job -f -n ds551-2026-spring-819f1f
```

Successful output ends with log lines similar to:

```
INFO Wrote … rows to event_count_by_location
INFO Wrote … rows to severity_trend
INFO Wrote … rows to event_type_distribution
INFO Wrote … rows to vaccination_coverage
INFO === Phase 2 Analytics complete ===
```

### Step 5 — Verify results in PostgreSQL

Get the postgres pod name:

```bash
oc get pods -l app=postgres -n ds551-2026-spring-819f1f
```

Query each analytics table:

```bash
# Analytic 1 — event count by location
oc exec <postgres-pod> -- psql -U epidemic -d epidemic \
  -c "SELECT location, event_count FROM event_count_by_location ORDER BY event_count DESC;"

# Analytic 2 — severity trend over time
oc exec <postgres-pod> -- psql -U epidemic -d epidemic \
  -c "SELECT window_start, severity, event_type, event_count FROM severity_trend ORDER BY window_start LIMIT 10;"

# Analytic 3 — event type distribution
oc exec <postgres-pod> -- psql -U epidemic -d epidemic \
  -c "SELECT event_type, event_count, percentage FROM event_type_distribution;"

# Analytic 4 — vaccination coverage (Change Order CO-2026-01)
oc exec <postgres-pod> -- psql -U epidemic -d epidemic \
  -c "SELECT region, vaccine_type, dose_number, record_count FROM vaccination_coverage ORDER BY computed_at DESC LIMIT 20;"
```

### Re-running the job

```bash
oc delete job epidemic-analytics-job -n ds551-2026-spring-819f1f
oc apply  -f k8s/spark-job.yaml      -n ds551-2026-spring-819f1f
```

---

## Verified Output (April 15, 2026)

**Analytic 1 — Event Count by Location**
```
  location  | event_count
------------+-------------
 Boston     |          30
 Brookline  |          30
 Cambridge  |          30
 Quincy     |          30
 Somerville |          30
```

**Analytic 2 — Severity Trend Over Time (first 10 rows)**
```
      window_start      | severity |     event_type     | event_count
------------------------+----------+--------------------+-------------
 2026-04-14 19:00:00+00 | severe   | hospital_admission |           1
 2026-04-14 19:00:00+00 | mild     | symptom_report     |           2
 2026-04-14 19:00:00+00 | moderate | clinic_visit       |           2
 2026-04-14 20:00:00+00 | mild     | symptom_report     |          10
 2026-04-14 20:00:00+00 | moderate | clinic_visit       |          12
 2026-04-14 20:00:00+00 | severe   | hospital_admission |           6
 2026-04-14 21:00:00+00 | moderate | clinic_visit       |          12
 2026-04-14 21:00:00+00 | severe   | hospital_admission |           8
 2026-04-14 21:00:00+00 | mild     | symptom_report     |           8
 2026-04-14 22:00:00+00 | mild     | symptom_report     |          10
```

**Analytic 3 — Event Type Distribution**
```
     event_type     | event_count | percentage
--------------------+-------------+------------
 clinic_visit       |          50 |      33.33
 hospital_admission |          50 |      33.33
 symptom_report     |          50 |      33.33
```

---

## Challenges and Solutions

| Challenge | Solution |
|-----------|----------|
| `timescale/timescaledb` image could not be pulled | Switched to `postgres:15` (Docker Hub, same registry used in Phase 1) |
| PostgreSQL crashed with `lost+found` error on PVC mount | Set `PGDATA=/var/lib/postgresql/data/pgdata` so PostgreSQL initializes into a subdirectory, not the PVC root |
| Early prototype considered pandas-only | Production path standardized on PySpark in the upstream Spark image for parity with course Spark requirements |
| Namespace PVC quota at 2/2 | Scaled down `mysql` StatefulSet to 0, deleted `mysql-data-pvc` to free one slot |
| `solution.raw` topic empty (event generator paused, 7-day retention expired) | Used a temporary `oc run` pod to run `produce_events.py` and seed 150 enriched events directly into the typed topics |
