# Architecture Documentation

---

## System Overview

The Epidemic Engine is a streaming data platform that ingests synthetic epidemiological events, validates and enriches them, and routes them to typed output topics. Phase 1 implements the ingestion and routing layer using Tekton Pipelines on OpenShift. Later phases will add analytics and persistent storage.

## End-to-End Architecture Diagram

```
┌─────────────────────────────────────────────────────────────────┐
│                        DATA SOURCE                              │
│              Synthetic Epidemiological Event Generator          │
│         (produces symptom_report, clinic_visit,                 │
│          hospital_admission events as JSON)                     │
└──────────────────────────┬──────────────────────────────────────┘
                           │
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│                     KAFKA — RAW TOPIC                           │
│                  ds551-s26.solution.raw                         │
└──────────────────────────┬──────────────────────────────────────┘
                           │
              ┌────────────▼────────────┐
              │   TEKTON TASK (Phase 1) │
              │     validate-events     │
              │  - checks required      │
              │    fields               │
              │  - validates event_type │
              │  - validates ISO 8601   │
              │    timestamp            │
              │  - drops invalid events │
              └────────────┬────────────┘
                           │
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│                   KAFKA — VALIDATED TOPIC                       │
│                 ds551-s26.team09.validated                      │
└──────────────────────────┬──────────────────────────────────────┘
                           │
              ┌────────────▼────────────┐
              │   TEKTON TASK (Phase 1) │
              │     route-and-enrich    │
              │  - adds team_id,        │
              │    processing_timestamp,│
              │    event_source         │
              │  - routes by event_type │
              └────────────┬────────────┘
                           │
          ┌────────────────┼────────────────┐
          ▼                ▼                ▼
  ds551-s26.team09  ds551-s26.team09  ds551-s26.team09
  .symptom_reports  .clinic_visits    .hospital_admissions
          │                │                │
          └────────────────┼────────────────┘
                           │
              ┌────────────▼────────────┐
              │   SPARK JOBS (Phase 2)  │
              │                         │
              │  1. Event count by      │
              │     location            │
              │  2. Severity trend      │
              │     over time           │
              │  3. Event type          │
              │     distribution        │
              └────────────┬────────────┘
                           │
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│                DATABASE — PostgreSQL / TimescaleDB              │
│         Stores aggregated results, time-series metrics,         │
│                  and processed event records                    │
└──────────┬──────────────────────────────────┬───────────────────┘
           │                                  │
           ▼                                  ▼
┌──────────────────────┐          ┌───────────────────────┐
│  REST API (Phase 3)  │          │  Dashboard (Phase 3)  │
│  FastAPI service     │          │  Grafana connected to │
│  serves analytics    │          │  TimescaleDB —        │
│  by location, time,  │          │  real-time charts of  │
│  event type          │          │  trends & hotspots    │
└──────────────────────┘          └───────────────────────┘
                           │
              ┌────────────▼────────────┐
              │  ALERTING (Phase 3)     │
              │  Spark Structured       │
              │  Streaming monitors     │
              │  rolling event counts   │
              │  — triggers alert if    │
              │  spike >2x baseline     │
              │  in a 5-min window      │
              └─────────────────────────┘
```

## Data Flow

```text
Event Generator
      |
      v
Kafka: ds551-s26.team09.raw
      |
      v
Tekton Task: validate-events
  - Checks required fields: event_id, event_type, patient_id, timestamp
  - Validates event_type is one of: symptom_report, clinic_visit, hospital_admission
  - Validates timestamp is ISO 8601
  - Drops and logs invalid events
      |
      v
Kafka: ds551-s26.team09.validated
      |
      v
Tekton Task: route-and-enrich
  - Adds: team_id, processing_timestamp, event_source
  - Routes by event_type
      |
      +---> Kafka: ds551-s26.team09.symptom_reports
      +---> Kafka: ds551-s26.team09.clinic_visits
      +---> Kafka: ds551-s26.team09.hospital_admissions
      |
      v
[Phase 2: Analytics + Storage]
```

## Components

### Phase 1: Tekton Ingestion Pipeline

Two Tekton Tasks run sequentially in a Pipeline:

**`validate-events`**
- Reads from the raw topic using `kafka-python-ng`
- Validates schema and discards malformed events
- Writes clean events to the validated topic
- Uses `python:3.11-slim` with inline dependency installation

**`route-and-enrich`**
- Reads from the validated topic
- Adds three enrichment fields to every event: `team_id`, `processing_timestamp`, `event_source`
- Routes events to one of three typed output topics based on `event_type`

The two tasks are chained via `runAfter` in the Pipeline spec, ensuring strict ordering.

### Later Phases

**Phase 2 — Analytics and Storage:**
- Spark jobs will read from the three typed topics (`symptom_reports`, `clinic_visits`, `hospital_admissions`) and compute the following aggregations:
  1. **Event Count by Location** — counts events grouped by `location` field across all three topics; useful for identifying geographic hotspots and regions with elevated epidemic activity
  2. **Severity Trend Over Time** — computes a time-windowed aggregation of events grouped by `severity` and `event_type`; useful for detecting whether conditions are escalating, e.g. a rise in high-severity `hospital_admission` events signals a worsening outbreak
  3. **Event Type Distribution** — tracks the proportion of `symptom_report` vs `clinic_visit` vs `hospital_admission` events over rolling time windows; useful for monitoring the progression of the epidemic (e.g. a shift from symptom reports toward hospital admissions indicates disease severity is increasing)
- Results will be persisted to a PostgreSQL/TimescaleDB database for querying

**Phase 3 — Integration and Extension:**
- Downstream APIs or dashboards consuming from the typed topics
- Possible alerting on anomalous event patterns

## Technology Choices

**Kafka / Topic Design:**
- One raw input topic → one validated topic → three typed output topics
- Why: separating validation from routing keeps each stage single-responsibility and makes it easy to add new event types later by adding a new output topic without changing the validation logic

**Tekton Task Design:**
- Two tasks rather than one combined task
- Why: decouples validation logic from enrichment/routing, making each independently testable and replaceable

**Planned database for later phases:** PostgreSQL (or a time-series DB such as TimescaleDB)
- Why: epidemiological event data is time-ordered and benefits from time-range queries; PostgreSQL with the TimescaleDB extension handles both structured storage and time-series analytics efficiently

## Deployment

The pipeline is deployed on OpenShift in namespace `ds551-2026-spring-819f1f`.

```bash
oc apply -f tekton/tasks.yaml -n ds551-2026-spring-819f1f
oc apply -f tekton/pipeline.yaml -n ds551-2026-spring-819f1f
oc apply -f tekton/pipelinerun.yaml -n ds551-2026-spring-819f1f
```

Each PipelineRun processes a batch of events (default 100) from the raw topic, validates them, and routes enriched events to the typed output topics.

## Kafka Bootstrap

```
my-cluster-kafka-bootstrap.ds551-2026-spring-9ab13b.svc.cluster.local:9092
```

This address is only reachable from within the OpenShift cluster, which is where all Tekton task pods run.
