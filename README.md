# Team 09 — Epidemic Engine

**DS-551 Data Engineering at Scale — Spring 2026**

---

## Project Overview

The Epidemic Engine is a cloud-native data platform that processes synthetic epidemiological events in real time. Raw events are ingested from Kafka, validated for schema correctness, enriched with metadata, and routed to typed output topics based on event type. The platform is built on Apache Kafka, Tekton Pipelines, and OpenShift.

---

## Team Members

- Abdul Majid — Pipeline implementation, Kafka integration
- Jiasong Huang — Validation logic, testing
- Abdul Rafay — Enrichment and routing, deployment
- Abhishek Sharma — Architecture design, documentation

---

## Architecture

Raw events flow from the event generator into Kafka, where a Tekton pipeline picks them up, validates their schema, enriches them with team metadata, and routes them to three typed topics.

```
Event Generator
      |
      v
ds551-s26.team09.raw   (Kafka)
      |
      v
[validate-events Task]  — drops invalid events
      |
      v
ds551-s26.team09.validated  (Kafka)
      |
      v
[route-and-enrich Task]  — adds team_id, processing_timestamp, event_source
      |
      +---> ds551-s26.team09.symptom_reports  ─┐
      +---> ds551-s26.team09.clinic_visits    ─┼─► [Spark Job] ─► TimescaleDB
      +---> ds551-s26.team09.hospital_admissions ─┘
```

See `docs/architecture.md` for detailed architecture documentation.

---

## Quick Start

Use `INSTRUCTIONS.md` as the course-staff requirements document.

### Current Active Scope

- Architecture Plan
- Phase 1 — Tekton Pipeline

### Phase 1 Deployment

```bash
oc apply -f tekton/tasks.yaml -n ds551-2026-spring-819f1f
oc apply -f tekton/pipeline.yaml -n ds551-2026-spring-819f1f
oc apply -f tekton/pipelinerun.yaml -n ds551-2026-spring-819f1f
oc get pipelinerun -n ds551-2026-spring-819f1f
```

### Verification

```bash
oc get taskrun -n ds551-2026-spring-819f1f
oc logs -n ds551-2026-spring-819f1f <validate-events-pod> | grep "Done"
oc logs -n ds551-2026-spring-819f1f <route-and-enrich-pod> | grep "Done"
```

---

## Repository Structure

```text
├── README.md
├── INSTRUCTIONS.md
├── docs/
│   ├── architecture.md
│   ├── genai-usage.md
│   ├── kafka-tips.md
│   ├── spark-tips.md
│   └── tekton-tips.md
├── tekton/
│   ├── tasks.yaml
│   ├── pipeline.yaml
│   ├── pipelinerun.yaml
│   └── README.md
├── spark/
│   └── [used in Phase 2]
└── k8s/
    └── [used in later phases]
```

---

## Phase Status

### Architecture Plan ✅
- [x] Database choice documented
- [x] Planned analytics described
- [x] Team roles assigned

### Phase 1: Tekton Pipeline ✅
- [x] `validate-events` task implemented
- [x] `route-and-enrich` task implemented
- [x] Pipeline runs successfully
- [x] Typed topics receiving events
- [x] `tekton/README.md` complete

### Phase 2: Spark Analytics ✅
- [x] TimescaleDB deployed via `k8s/postgres.yaml`
- [x] PySpark analytics job implemented in `spark/analytics.py`
- [x] Analytic 1: Event Count by Location
- [x] Analytic 2: Severity Trend Over Time (1-hour windows)
- [x] Analytic 3: Event Type Distribution
- [x] Results written to TimescaleDB via `k8s/spark-job.yaml`
- [x] `spark/README.md` complete

---

## Documentation

- **Requirements:** `INSTRUCTIONS.md`
- **Architecture:** `docs/architecture.md`
- **GenAI Usage:** `docs/genai-usage.md`
- **Kafka Tips:** `docs/kafka-tips.md`
- **Spark Tips:** `docs/spark-tips.md`
- **Tekton Tips:** `docs/tekton-tips.md`
- **Phase 1 Pipeline Notes:** `tekton/README.md`
- **Phase 2 Analytics Notes:** `spark/README.md`
