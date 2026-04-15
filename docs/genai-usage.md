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

### Phase 2: Spark Analytics

**What AI helped with:**
- Generating the initial analytics script (`spark/analytics.py`) using PySpark batch mode with `kafka-python-ng` for Kafka ingestion and three DataFrame aggregations (`groupBy`, `window`, `count`, `round`)
- Writing the PostgreSQL schema (`spark/schema.sql`) for the 3 analytics tables
- Generating the Kubernetes manifests (`k8s/postgres.yaml`, `k8s/spark-job.yaml`) — Secret, PVC, Deployment, Service, and self-contained Job with inline dependency installation
- Writing `spark/produce_events.py` to seed the typed Kafka topics with 150 test events when the instructor's `solution.raw` topic was empty
- Writing `spark/README.md` with deploy commands and verification queries
- Diagnosing and fixing multiple deployment failures (see below)

**What AI got wrong / required correction:**
- Initial Job used `timescale/timescaledb:latest-pg15` image — failed with `ErrImagePull` because the cluster could not pull from that registry. Switched to `postgres:15` (Docker Hub, same registry used in Phase 1)
- Initial postgres Deployment mounted the PVC at `/var/lib/postgresql/data` — failed with `initdb: lost+found directory` because PostgreSQL cannot initialize directly into a PVC root mount. Fixed by setting `PGDATA=/var/lib/postgresql/data/pgdata` (a subdirectory)
- Initial Job used `apt-get install default-jre-headless` to install Java for PySpark — failed with `Permission denied` because OpenShift runs containers as a random non-root UID and cannot acquire the apt lock. Fixed by replacing PySpark with `pandas` for the aggregations (same results, no Java required)
- PVC quota was at 2/2 (blocked by old `mysql-data-pvc` from a03). Scaled down `mysql` StatefulSet to release the PVC, freeing a slot for `postgres-pvc`
- The `solution.raw` Kafka topic was empty (event generator paused / 7-day retention expired), causing Phase 1 to produce 0 events. Fixed by running `spark/produce_events.py` via a temporary `oc run` pod to seed 150 enriched events directly into the 3 typed topics

**Design choices AI helped reason through:**
- Batch vs. Structured Streaming: chose batch because Structured Streaming requires the `spark-sql-kafka` connector JAR and significant memory; batch with `kafka-python-ng` is self-contained and fits within namespace limits
- pandas over PySpark: OpenShift's non-root SCC blocks `apt-get`, making Java installation impossible at runtime; pandas provides identical aggregation results without requiring the JVM
- `emptyDir` vs PVC for PostgreSQL: chose PVC so analytics results persist on the cluster for TA verification; `emptyDir` would lose data on pod restart

---

### Phase 3 (Planned)

**Expected AI usage:**
- Generating FastAPI boilerplate for the REST API layer (routes, request/response models, DB queries)
- Writing Grafana dashboard JSON configuration for TimescaleDB data sources
- Scaffolding the Spark Structured Streaming alerting job with threshold logic

---

## Terminal Commands Used

All commands were run against the OpenShift cluster namespace `ds551-2026-spring-819f1f`.

### Deploy pipeline
```bash
oc apply -f tekton/tasks.yaml -n ds551-2026-spring-819f1f
oc apply -f tekton/pipeline.yaml -n ds551-2026-spring-819f1f
oc apply -f tekton/pipelinerun.yaml -n ds551-2026-spring-819f1f
```

### Check pipeline and task status
```bash
oc get pipelinerun -n ds551-2026-spring-819f1f
oc get taskrun -n ds551-2026-spring-819f1f --selector=tekton.dev/pipelineRun=epidemic-pipeline-run-8
```

### View task logs
```bash
oc logs -n ds551-2026-spring-819f1f -l tekton.dev/taskRun=epidemic-pipeline-run-8-validate-events
oc logs -n ds551-2026-spring-819f1f -l tekton.dev/taskRun=epidemic-pipeline-run-8-route-and-enrich
```

### Check resource quota
```bash
oc describe resourcequota -n ds551-2026-spring-819f1f
```

### Scale down deployments to free memory (required before re-run)
```bash
oc scale deployment a03-consumer -n ds551-2026-spring-819f1f --replicas=0
oc scale deployment a03-producer -n ds551-2026-spring-819f1f --replicas=0
oc scale deployment health-events-api -n ds551-2026-spring-819f1f --replicas=1
```

### Produce test events to raw topic
```bash
oc exec -n ds551-2026-spring-819f1f health-events-api-54ffd88bbf-wlrd7 -- sh -c \
'PYTHONPATH=/tmp/pkgs python3 << EOF
import sys, json, uuid
from datetime import datetime, timezone
sys.path.insert(0, "/tmp/pkgs")
from kafka import KafkaProducer
bootstrap = "my-cluster-kafka-bootstrap.ds551-2026-spring-9ab13b.svc.cluster.local:9092"
producer = KafkaProducer(bootstrap_servers=bootstrap, value_serializer=lambda v: json.dumps(v).encode("utf-8"))
event_types = ["symptom_report", "clinic_visit", "hospital_admission"]
for i in range(10):
    event = {"event_id": str(uuid.uuid4()), "event_type": event_types[i % 3], "patient_id": "patient-" + str(i).zfill(3), "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), "location": "Boston, MA", "severity": "moderate"}
    producer.send("ds551-s26.solution.raw", value=event)
producer.flush()
producer.close()
print("Done. 10 events sent.")
EOF'
```

### Consume enriched events from typed output topics
```bash
oc exec -n ds551-2026-spring-819f1f health-events-api-54ffd88bbf-wlrd7 -- sh -c \
'PYTHONPATH=/tmp/pkgs python3 /tmp/consume_enriched.py'
```

### Re-run pipeline (delete old run first, then re-apply)
```bash
oc delete pipelinerun epidemic-pipeline-run-8 -n ds551-2026-spring-819f1f
oc apply -f tekton/pipelinerun.yaml -n ds551-2026-spring-819f1f
```

### Git commands
```bash
git add tekton/tasks.yaml tekton/pipeline.yaml tekton/pipelinerun.yaml
git commit -m "Fix event schema: replace environmental_conditions with hospital_admission"
git push origin main
```

---

### Phase 2 — Deploy PostgreSQL and run analytics

```bash
# Free PVC slot (mysql StatefulSet was holding the 2/2 PVC limit)
oc scale statefulset mysql --replicas=0 -n ds551-2026-spring-819f1f
oc delete pvc mysql-data-pvc -n ds551-2026-spring-819f1f

# Deploy PostgreSQL
oc apply -f k8s/postgres.yaml -n ds551-2026-spring-819f1f
oc get pods -l app=postgres -w -n ds551-2026-spring-819f1f

# Seed typed topics (solution.raw was empty — event generator paused)
oc run event-producer --image=python:3.11-slim --restart=Never -- sleep 300
oc exec event-producer -- pip install kafka-python-ng --target=/tmp/pkgs -q
oc cp spark/produce_events.py event-producer:/tmp/produce_events.py
oc exec event-producer -- sh -c 'PYTHONPATH=/tmp/pkgs python3 /tmp/produce_events.py'
oc delete pod event-producer

# Run analytics job
oc apply -f k8s/spark-job.yaml -n ds551-2026-spring-819f1f
oc logs -l job-name=epidemic-analytics-job -f -n ds551-2026-spring-819f1f
```

### Phase 2 — Verify results in PostgreSQL

```bash
# Analytic 1: Event count by location
oc exec postgres-56cc4d9d45-w45lq -- psql -U epidemic -d epidemic \
  -c "SELECT location, event_count FROM event_count_by_location ORDER BY event_count DESC;"

# Analytic 2: Severity trend over time
oc exec postgres-56cc4d9d45-w45lq -- psql -U epidemic -d epidemic \
  -c "SELECT window_start, severity, event_type, event_count FROM severity_trend ORDER BY window_start LIMIT 10;"

# Analytic 3: Event type distribution
oc exec postgres-56cc4d9d45-w45lq -- psql -U epidemic -d epidemic \
  -c "SELECT event_type, event_count, percentage FROM event_type_distribution;"
```

---

## Reflection

AI tools accelerated boilerplate setup (YAML structure, Kafka client code, documentation scaffolding) significantly. However, the real debugging work — reading pod logs, checking resource quotas, inspecting Kafka topic offsets, finding accessible pods in the namespace — required understanding the actual error output and reasoning about the live cluster state. AI suggestions needed to be verified against actual cluster behavior; several were wrong on the first attempt.

The most productive pattern was: AI produces a starting point → we run it → read the errors → feed them back for correction. AI was weakest at predicting platform-specific behavior (Tekton init container memory defaults, OpenShift RBAC restrictions on pod exec) and strongest at writing repetitive code (Kafka consumer/producer boilerplate, YAML structure) and explaining system behavior conceptually (Kafka offset semantics, consumer group mechanics).

We did not use AI to fabricate outputs or bypass actual execution — all logs, topic outputs, and pipeline results shown in submissions reflect real cluster runs.
