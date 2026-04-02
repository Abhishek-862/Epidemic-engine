# GenAI Usage Documentation

**Team 09 — Epidemic Engine**
**DS-551 Data Engineering at Scale — Spring 2026**

---

## AI Tools Used

| Tool | Version / Interface | Used In |
|------|---------------------|---------|
| Claude (Anthropic) | Claude Sonnet 4.6 via Claude Code CLI | Phase 1, Architecture, Documentation |

---

## How We Used AI

### Phase 1: Tekton Pipeline

**What AI helped with:**
- Generating the initial structure of `tasks.yaml`, `pipeline.yaml`, and `pipelinerun.yaml`
- Writing the Python Kafka consumer/producer logic inside Tekton task scripts
- Diagnosing the `ExceededResourceQuota` error and determining that resource limits needed to be added to task steps to satisfy the namespace LimitRange
- Identifying that `kafka-python` breaks on Python 3.11+ and confirming `kafka-python-ng` as the correct replacement
- Fixing the ISO 8601 timestamp validator — the initial implementation used `strptime` with a fixed set of format strings, which missed the `+00:00` timezone offset with microseconds format that the actual event generator produces; the fix was to use `datetime.fromisoformat()`
- Identifying that `auto_offset_reset="earliest"` does not reset a consumer group that already has committed offsets, and switching to `group_id=None` with `enable_auto_commit=False` to always read from the beginning
- Re-running the pipeline after Kafka message retention expired (7-day TTL), including producing fresh test events, resolving a second `ExceededResourceQuota` caused by accumulated namespace memory usage, and consuming enriched output from the three typed topics to verify enrichment fields (`team_id`, `processing_timestamp`, `event_source`)
- Correcting the event schema after instructor feedback: the spec defines `symptom_report`, `clinic_visit`, and `hospital_admission` as the three valid event types — not `environmental_conditions`. Updated `VALID_EVENT_TYPES` in `validate-events`, the `ROUTE_MAP` in `route-and-enrich`, and renamed the output topic parameter to `hospital-admissions-topic` pointing to `ds551-s26.team09.hospital_admissions` across `tasks.yaml`, `pipeline.yaml`, and `pipelinerun.yaml`. Re-ran the pipeline to confirm `hospital_admission` events are correctly routed and `environmental_conditions` events are rejected as invalid

**What AI got wrong / required correction:**
- The initial `is_iso8601()` function only handled a fixed list of timestamp formats and rejected all real events from the generator (`2026-03-23T00:00:53.438826+00:00`). We identified this by reading the WARNING logs from the validate-events task and corrected it using `datetime.fromisoformat()`
- AI suggested resource limits of `500m CPU / 512Mi memory` per step, but the Tekton init containers (injected by the platform) use the namespace LimitRange defaults (`1 CPU / 4Gi memory`), causing repeated `ExceededResourceQuota` failures. Resolving this required freeing memory in the namespace by scaling down unused deployments from a prior assignment
- AI initially used a fixed consumer group ID (`validate-events-team09`), which caused 0 events to be processed on subsequent runs because Kafka had already committed offsets for that group. Switching to `group_id=None` fixed this
- Initial implementation used `environmental_conditions` as the third event type, which did not match the course spec. The correct third type is `hospital_admission` routed to `ds551-s26.team09.hospital_admissions`. This was caught via instructor feedback and corrected by updating all three Tekton YAML files and re-deploying
- When attempting to consume from typed output topics, AI tried several approaches (creating a consumer pod with `oc run`, exec into Kafka broker pod, exec into completed TaskRun pods) before finding a running pod with Python available (`health-events-api`) that could execute the Kafka consumer script

**Example prompts that worked well:**
- "Walk me through step by step as team 09 for phase 1 only"
- "The taskrun shows ExceededResourceQuota — how do I fix it?"
- "validate-events logs show valid=0 invalid=30 with 'unparseable timestamp' — what's wrong?"
- "Your pipeline ran successfully on Monday and processed 10,000 events. On Tuesday you run it again with the same PipelineRun configuration. How many events does route-and-enrich process on Tuesday, and why?"  "this was kevin's april fool quiz"

---

### Architecture & Documentation

**What AI helped with:**
- Drafting the full end-to-end architecture description and ASCII diagram covering all three phases (ingestion, analytics, downstream capabilities)
- Writing the `docs/architecture.md` file including technology choice rationale (Kafka topic design, Tekton task separation, TimescaleDB selection)
- Populating `tekton/README.md` with deployment instructions, design decisions, and known limitations
- Answering assignment submission questions about topic names, enrichment fields, pipeline execution evidence, and team role division

---

### Phase 2 (Planned)

**Expected AI usage:**
- Scaffolding PySpark job structure for reading from Kafka typed topics using Structured Streaming
- Writing aggregation logic for event count by location, severity trends, and event type distribution
- Generating the TimescaleDB schema for persisting aggregation results
- Debugging Spark-Kafka connector configuration on OpenShift

---

### Phase 3 (Planned)

**Expected AI usage:**
- Generating FastAPI boilerplate for the REST API layer (routes, request/response models, DB queries)
- Writing Grafana dashboard JSON configuration for TimescaleDB data sources
- Scaffolding the Spark Structured Streaming alerting job with threshold logic

---

## Reflection

AI tools accelerated boilerplate setup (YAML structure, Kafka client code, documentation scaffolding) significantly. However, the real debugging work — reading pod logs, checking resource quotas, inspecting Kafka topic offsets, finding accessible pods in the namespace — required understanding the actual error output and reasoning about the live cluster state. AI suggestions needed to be verified against actual cluster behavior; several were wrong on the first attempt.

The most productive pattern was: AI produces a starting point → we run it → read the errors → feed them back for correction. AI was weakest at predicting platform-specific behavior (Tekton init container memory defaults, OpenShift RBAC restrictions on pod exec) and strongest at writing repetitive code (Kafka consumer/producer boilerplate, YAML structure) and explaining system behavior conceptually (Kafka offset semantics, consumer group mechanics).

We did not use AI to fabricate outputs or bypass actual execution — all logs, topic outputs, and pipeline results shown in submissions reflect real cluster runs.
