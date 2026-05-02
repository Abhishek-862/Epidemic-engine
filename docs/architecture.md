# Architecture Documentation — Epidemic Engine (Team 09)

**DS-551 · Phases 1 + 2 + 2.5 + 3 · Final**  
**Team:** Abdul Majid · Jiasong Huang · Abdul Rafay · Abhishek Sharma  
**Namespace:** `ds551-2026-spring-819f1f`

---

## System Overview

The Epidemic Engine is a cloud-native data platform that ingests synthetic
epidemiological events from Kafka, validates and routes them through a Tekton
pipeline, aggregates them with PySpark into PostgreSQL, and exposes insights
through alerting, outbreak prediction, data quality monitoring, and notebook
visualizations. A Change Order (CO-2026-01) added a fourth event type
(`vaccination_record`) that flows through a dedicated path end-to-end.

---

## End-to-End Architecture Diagram

```
┌──────────────────────────────────────────────────────────────────────┐
│                         DATA SOURCE                                  │
│            Synthetic Epidemiological Event Generator                 │
│   Produces: symptom_report · clinic_visit · hospital_admission       │
│             vaccination_record  (schema_version: 2, CO-2026-01)      │
└───────────────────────────────┬──────────────────────────────────────┘
                                │
                                ▼
              Kafka: ds551-s26.team09.raw
              (team09 broker: kafka-team09.ds551-2026-spring-819f1f)
                                │
               ┌────────────────▼─────────────────┐
               │     TEKTON TASK — validate-events │  Phase 1
               │  • Required fields check          │
               │  • event_type whitelist           │
               │  • ISO 8601 timestamp check       │
               │  • vaccination_record extra-field │
               │    check (CO-2026-01)             │
               │  • synthesises event_id from      │
               │    record_id / visit_id / etc.    │
               └────────────────┬─────────────────┘
                                │
              Kafka: ds551-s26.team09.validated
                                │
               ┌────────────────▼─────────────────┐
               │   TEKTON TASK — route-and-enrich  │  Phase 1
               │  • Enriches: team_id,             │
               │    processing_timestamp,          │
               │    event_source                   │
               │  • Routes by event_type           │
               └──┬──────────┬──────────┬──────┬──┘
                  │          │          │      │
                  ▼          ▼          ▼      ▼
          .symptom_  .clinic_  .hospital_  .vaccination_
          reports    visits    admissions  records
                  │          │          │      │
                  └──────────┴────┬─────┘      │
                                  │            │
               ┌──────────────────▼────────────▼──────────────┐
               │       SPARK ANALYTICS JOB (K8s Job)          │  Phase 2
               │  image: apache/spark:3.5.0                   │
               │                                              │
               │  Analytic 1: event_count_by_location         │
               │  Analytic 2: severity_trend (1-hr windows)   │
               │  Analytic 3: event_type_distribution         │
               │  Analytic 4: vaccination_coverage (CO-2026)  │
               └──────────────────────┬───────────────────────┘
                                      │
                                      ▼
┌─────────────────────────────────────────────────────────────────────┐
│                    PostgreSQL 15  (postgres-service)                 │
│                                                                     │
│  Phase 2 tables                                                     │
│    event_count_by_location      severity_trend                      │
│    event_type_distribution      vaccination_coverage                │
│                                                                     │
│  Phase 2.5 tables                                                   │
│    hourly_admissions_by_location   admission_forecast               │
│    forecast_model_runs             forecast_anomalies               │
│    pipeline_health                 job_runs                         │
│                                                                     │
│  Phase 3 tables                                                     │
│    pipeline_alerts                                                  │
└──────────┬───────────────────────────────────────────┬─────────────┘
           │                                           │
           ▼                                           ▼
┌──────────────────────────┐             ┌─────────────────────────────┐
│  OUTBREAK PREDICTION     │  Phase 2.5  │  DATA QUALITY MONITOR       │  Phase 3
│  phase25/feature1-       │             │  data_quality/monitor.py    │
│  forecast/forecast.py    │             │                             │
│  • Prophet / SARIMA /    │             │  18 checks across 4 tables: │
│    seasonal-naive        │             │  freshness · row_count      │
│  • 48-hr per-location    │             │  non_negative · completeness│
│    forecast              │             │  pct_sum · dose_range       │
│  • 95% confidence band   │             │  idempotency                │
│  • K8s CronJob, hourly   │             │  Exits 1 if any check fails │
└──────────┬───────────────┘             └─────────────────────────────┘
           │
           ▼
┌──────────────────────────┐
│  ANOMALY DETECTION       │  Phase 2.5
│  phase25/feature2-       │
│  anomaly/anomaly.py      │
│  • Residual = actual −   │
│    yhat vs band          │
│  • mild / moderate /     │
│    severe by σ distance  │
│  • Idempotent UPSERT     │
└──────────┬───────────────┘
           │
           ▼
┌──────────────────────────────────────────────────────────────────────┐
│                   ADVANCED ALERTER                                   │  Phase 3
│                   alerting/alerter.py                               │
│                                                                     │
│  Condition 1 — event_spike                                          │
│    admission_count > 1.5×/2.0× 6-hour rolling baseline per loc.    │
│  Condition 2 — severity_escalation                                  │
│    % severe events > 20% (WARNING) / > 35% (CRITICAL)              │
│  Condition 3 — vaccination_gap  (CO-2026-01)                        │
│    dose-1 count > 2× dose-2 per region                             │
│                                                                     │
│  60-min deduplication window · severity: WARNING / CRITICAL         │
└──────────┬───────────────────────────────────────────┬─────────────┘
           │                                           │
           ▼                                           ▼
  Kafka: ds551-s26.team09.alerts            pipeline_alerts table
  (JSON alert messages)                     (PostgreSQL, persisted)

┌──────────────────────────────────────────────────────────────────────┐
│              NOTEBOOK VISUALIZATIONS                                 │  Phase 3
│              notebooks/analysis.ipynb                               │
│                                                                     │
│  Viz 1: Event Count by Location     — horizontal bar chart          │
│  Viz 2: Severity Trend Over Time    — line chart (1-hr windows)     │
│  Viz 3: Event Type Distribution     — donut chart                   │
│  Viz 4: Vaccination Coverage        — grouped bar (CO-2026-01)      │
└──────────────────────────────────────────────────────────────────────┘
```

---

## Kafka Topics

| Topic | Direction | Producer | Consumer |
|-------|-----------|----------|----------|
| `ds551-s26.team09.raw` | input | Event Generator | validate-events |
| `ds551-s26.team09.validated` | internal | validate-events | route-and-enrich |
| `ds551-s26.team09.symptom_reports` | output | route-and-enrich | Spark analytics |
| `ds551-s26.team09.clinic_visits` | output | route-and-enrich | Spark analytics |
| `ds551-s26.team09.hospital_admissions` | output | route-and-enrich | Spark analytics + forecast |
| `ds551-s26.team09.vaccination_records` | output (CO-2026-01) | route-and-enrich | Spark analytics |
| `ds551-s26.team09.alerts` | output | alerter.py | downstream consumers |

**Kafka bootstrap (team09 broker):**
`kafka-team09.ds551-2026-spring-819f1f.svc.cluster.local:9092`

---

## PostgreSQL Tables

| Table | Phase | Written by | Purpose |
|-------|-------|-----------|---------|
| `event_count_by_location` | 2 | Spark job | Total events per city per run |
| `severity_trend` | 2 | Spark job | Hourly event counts by severity + event_type |
| `event_type_distribution` | 2 | Spark job | % share of each event type per run |
| `vaccination_coverage` | 2 / CO-2026-01 | Spark job | Doses by region, vaccine_type, dose_number |
| `hourly_admissions_by_location` | 2.5 | seed / rollup | Per-location hourly admission counts (forecast input) |
| `admission_forecast` | 2.5 | forecast.py | 48-hour yhat + confidence band per location |
| `forecast_model_runs` | 2.5 | forecast.py | Run metadata, model used, rows written |
| `forecast_anomalies` | 2.5 | anomaly.py | Hours where actual fell outside forecast band |
| `pipeline_health` | 2.5 | health_monitor.py | Data freshness status per analytics table |
| `job_runs` | 2.5 | idempotent_writer.py | Crash-safe run tracking for analytics job |
| `pipeline_alerts` | 3 | alerter.py | Fired alert history for deduplication + audit |

---

## Component Index

| File | Phase | Role |
|------|-------|------|
| `tekton/tasks.yaml` | 1 | validate-events + route-and-enrich Task definitions |
| `tekton/pipeline.yaml` | 1 | Pipeline chaining the two tasks with runAfter |
| `tekton/pipelinerun.yaml` | 1 | Live param values, bumped to run-15 for CO-2026-01 |
| `k8s/postgres.yaml` | 2 | PostgreSQL 15 Deployment + PVC + Secret + Service |
| `k8s/spark-job.yaml` | 2 | Kubernetes Job — schema setup + PySpark analytics |
| `spark/analytics.py` | 2 | PySpark batch analytics (4 analytics, reads 4 Kafka topics) |
| `spark/schema.sql` | 2 | DDL for all 4 Phase 2 analytics tables |
| `phase25/feature1-forecast/forecast.py` | 2.5 | Prophet/SARIMA 48-hour outbreak prediction |
| `phase25/feature2-anomaly/anomaly.py` | 2.5 | Forecast-residual anomaly detection |
| `phase25/feature1/poc/health_monitor.py` | 2.5 | Data freshness monitor POC |
| `phase25/feature2/poc/idempotent_writer.py` | 2.5 | Crash-safe analytics writer POC |
| `alerting/alerter.py` | 3 | Advanced alerter — 3 conditions, Kafka + DB output |
| `data_quality/monitor.py` | 3 | Data quality monitor — 18 checks, exits 1 on failure |
| `notebooks/analysis.ipynb` | 3 | Jupyter visualizations of all 4 analytics tables |

---

## Phase 1 — Tekton Ingestion Pipeline

Two Tekton Tasks run sequentially via `runAfter`:

**`validate-events`**
- Reads from `ds551-s26.team09.raw` (team09 broker)
- Validates: required fields (`event_id`, `event_type`, `patient_id`, `timestamp`)
- Validates: `event_type` in `{symptom_report, clinic_visit, hospital_admission, vaccination_record}`
- Validates: ISO 8601 timestamp via `datetime.fromisoformat()`
- Synthesises `event_id` from `record_id` / `visit_id` / `admission_id` when absent
- Type-specific check for `vaccination_record`: requires `vaccine_type`, `dose_number`, `administered_at`, `region`
- Discards and logs invalid events; forwards valid events to `ds551-s26.team09.validated`

**`route-and-enrich`**
- Reads from `ds551-s26.team09.validated`
- Adds enrichment fields: `team_id`, `processing_timestamp`, `event_source`
- Routes by `event_type`:

| event_type | Output topic |
|-----------|-------------|
| `symptom_report` | `ds551-s26.team09.symptom_reports` |
| `clinic_visit` | `ds551-s26.team09.clinic_visits` |
| `hospital_admission` | `ds551-s26.team09.hospital_admissions` |
| `vaccination_record` | `ds551-s26.team09.vaccination_records` |

---

## Phase 2 — PySpark Analytics

`spark/analytics.py` runs as a Kubernetes Job (`k8s/spark-job.yaml`) using
`apache/spark:3.5.0`. It reads a batch of up to 500 events per topic and
computes four aggregations:

1. **Event Count by Location** — `groupBy(location).count()` across all three
   clinical topics; identifies geographic hotspots.
2. **Severity Trend Over Time** — 1-hour tumbling windows via `date_trunc`,
   grouped by `(window_start, window_end, severity, event_type)`; detects
   escalation from mild to severe.
3. **Event Type Distribution** — `groupBy(event_type).count()` with percentage;
   monitors epidemic progression from community reports toward hospital admissions.
4. **Vaccination Coverage** (CO-2026-01) — reads `vaccination_records` topic,
   groups by `(region, vaccine_type, dose_number)`; surfaces follow-up gaps.

Results are written to PostgreSQL via `psycopg2`.

---

## Phase 2.5 — Resilience and Observability

**Outbreak Prediction** (`phase25/feature1-forecast/forecast.py`)
- Trains one time-series model per location on `hourly_admissions_by_location`
- Model stack: Prophet (preferred) → SARIMA(1,1,1)(0,1,1,24) → seasonal-naive
- Produces 48-hour-ahead forecasts with 95% confidence bands
- Writes to `admission_forecast` + `forecast_model_runs` (run tracking)
- Runs as a Kubernetes CronJob (hourly)

**Anomaly Detection** (`phase25/feature2-anomaly/anomaly.py`)
- Joins `admission_forecast` with `hourly_admissions_by_location`
- Flags hours where actual falls outside the 95% forecast band
- Classifies by σ distance: mild / moderate / severe
- Idempotent UPSERT keyed on `(location, target_window_start)`

**Data Freshness Monitor** (`phase25/feature1/poc/health_monitor.py`)
- Queries `MAX(computed_at)` per analytics table
- Classifies as fresh / stale / critical / never-run
- Writes summary to `pipeline_health`

**Idempotent Analytics Writer** (`phase25/feature2/poc/idempotent_writer.py`)
- Tracks runs in `job_runs` table
- DELETE-before-INSERT keyed on `computed_at`
- Single transaction covering all three tables + `job_runs` update
- Demonstrates crash → rollback → clean re-run

---

## Phase 3 — Alerting, Quality, and Visualization

**Advanced Alerter** (`alerting/alerter.py`)
- Three detection conditions:
  1. `event_spike` — admission count > 1.5×/2.0× 6-hour rolling baseline per location
  2. `severity_escalation` — % severe events > 20%/35% in latest batch
  3. `vaccination_gap` — dose-1 count > 2× dose-2 per region (CO-2026-01)
- 60-minute deduplication window prevents alert storms
- Publishes JSON to `ds551-s26.team09.alerts` Kafka topic + `pipeline_alerts` table

**Data Quality Monitor** (`data_quality/monitor.py`)
- 18 checks across all 4 analytics tables + `job_runs`
- Checks: freshness, row_count, non_negative, location_coverage, severity_coverage,
  event_type completeness, percentage integrity, dose_range, idempotency
- Exits 0 (healthy) or 1 (any failure) — usable as a CI gate
- Runs locally with SQLite demo; switches to PostgreSQL via `PG_HOST` env var

**Notebook Visualizations** (`notebooks/analysis.ipynb`)
- Visualization 1: Event Count by Location (horizontal bar)
- Visualization 2: Severity Trend Over Time (line chart, 1-hour windows)
- Visualization 3: Event Type Distribution (donut chart)
- Visualization 4: Vaccination Coverage by Region and Vaccine Type (grouped bar)

---

## Change Order CO-2026-01 — vaccination_record

**New event type** published to `ds551-s26.team09.raw` alongside existing types:

```json
{
  "event_type": "vaccination_record",
  "schema_version": 2,
  "timestamp": "2026-04-27T14:32:00Z",
  "record_id": "VR123456",
  "patient_id": "P54321",
  "region": "Boston",
  "vaccine_type": "influenza",
  "dose_number": 1,
  "administered_at": "2026-04-27T14:30:00Z"
}
```

**Validator:** `vaccination_record` added to `VALID_EVENT_TYPES`. `enrich_event_id()`
synthesises `event_id` from `record_id`. Type-specific check enforces `vaccine_type`,
`dose_number`, `administered_at`, `region`. Missing any of these → discarded as invalid.

**Router:** routes to `ds551-s26.team09.vaccination_records` (dedicated topic).

**Analytic:** Analytic 4 (vaccination coverage) groups by `(region, vaccine_type, dose_number)`
→ `vaccination_coverage` PostgreSQL table.

**Alerter:** Condition 3 (`vaccination_gap`) uses `vaccination_coverage` to flag
regions where dose-1 > 2× dose-2, indicating patients who did not return for follow-up.

**schema_version:** All events now carry `schema_version: 2`. The validator accepts
it as an optional pass-through field and does not require it for backward compatibility.

---

## Technology Choices

| Decision | Choice | Reason |
|----------|--------|--------|
| Pipeline orchestration | Tekton on OpenShift | Course requirement; declarative YAML tasks, native K8s |
| Kafka client | `kafka-python-ng` | `kafka-python` breaks on Python 3.11+; ng fork is maintained |
| Analytics runtime | PySpark (local[*]) in K8s Job | Full Spark API without cluster overhead; `apache/spark:3.5.0` image bundles Java |
| Database | PostgreSQL 15 | Reliable, SQL-queryable, supports TimescaleDB extension if needed later |
| Forecast model | Prophet → SARIMA → naive | Automatic fallback ensures the CronJob always produces output regardless of installed libs |
| Alert deduplication | 60-min window in `pipeline_alerts` | Prevents alert storms on repeated Spark job runs without a separate state store |
| Analytics vs streaming | Batch (K8s Job) | Structured Streaming requires spark-sql-kafka JAR + additional memory; batch is self-contained |

---

## Deployment

```bash
# Phase 1 — Tekton
oc apply -f tekton/tasks.yaml    -n ds551-2026-spring-819f1f
oc apply -f tekton/pipeline.yaml -n ds551-2026-spring-819f1f
oc apply -f tekton/pipelinerun.yaml -n ds551-2026-spring-819f1f

# Phase 2 — PostgreSQL + Spark Job
oc apply -f k8s/postgres.yaml   -n ds551-2026-spring-819f1f
oc apply -f k8s/spark-job.yaml  -n ds551-2026-spring-819f1f

# Re-run Spark Job
oc delete job epidemic-analytics-job -n ds551-2026-spring-819f1f
oc apply  -f k8s/spark-job.yaml      -n ds551-2026-spring-819f1f

# Phase 3 — Alerter (run as Job or CronJob)
# python alerting/alerter.py  (with PG_HOST + KAFKA_BOOTSTRAP env vars)

# Phase 3 — Data Quality Monitor
# python data_quality/monitor.py  (with PG_HOST env var)
```
