# Phase 1 — Tekton Pipeline (Team 09)

## Pipeline Design

The pipeline has two sequential stages:

### Stage 1: `validate-events`
- Consumes from `ds551-s26.team09.raw` using `kafka-python-ng`
- Validates each event for:
  - Required fields: `event_id`, `event_type`, `patient_id`, `timestamp`
  - `event_type` must be one of: `symptom_report`, `clinic_visit`, `environmental_conditions`
  - `timestamp` must be a parseable ISO 8601 string
- Valid events are forwarded to `ds551-s26.team09.validated`
- Invalid events are logged and discarded

### Stage 2: `route-and-enrich`
- Consumes from `ds551-s26.team09.validated`
- Adds three enrichment fields to every event:
  - `team_id`: `"team09"`
  - `processing_timestamp`: current UTC time in ISO 8601 format
  - `event_source`: `"ds551-event-generator"`
- Routes enriched events to typed output topics:
  - `symptom_report` → `ds551-s26.team09.symptom_reports`
  - `clinic_visit` → `ds551-s26.team09.clinic_visits`
  - `environmental_conditions` → `ds551-s26.team09.environmental`

The two stages are chained in `pipeline.yaml` using `runAfter`, so Stage 2 only starts after Stage 1 completes.

Both tasks use the `python:3.11-slim` image and install `kafka-python-ng` inline at runtime.

---

## Deploy Commands

```bash
# Apply tasks, pipeline, and pipelinerun to your namespace
oc apply -f tekton/tasks.yaml -n ds551-2026-spring-819f1f
oc apply -f tekton/pipeline.yaml -n ds551-2026-spring-819f1f
oc apply -f tekton/pipelinerun.yaml -n ds551-2026-spring-819f1f
```

---

## Verification

Check pipeline and task run status:

```bash
oc get pipelinerun -n ds551-2026-spring-819f1f
oc get taskrun -n ds551-2026-spring-819f1f
```

View logs from a running task pod:

```bash
oc logs -f <taskrun-pod-name> -n ds551-2026-spring-819f1f
```

Consume from typed topics to confirm events are arriving:

```bash
# Check symptom_reports topic
oc run kafka-verify --rm -it \
  --image=quay.io/strimzi/kafka:latest-kafka-3.7.0 \
  --restart=Never -n ds551-2026-spring-819f1f -- \
  bin/kafka-console-consumer.sh \
  --bootstrap-server my-cluster-kafka-bootstrap.ds551-2026-spring-9ab13b.svc.cluster.local:9092 \
  --topic ds551-s26.team09.symptom_reports \
  --from-beginning --max-messages 5
```

Repeat for `ds551-s26.team09.clinic_visits` and `ds551-s26.team09.environmental`.

---

## Challenges and Solutions

- **`kafka-python` breaks on Python 3.11+** — solved by using `kafka-python-ng` instead.
- **`pip install` must be in the same `script:` block** — each Tekton step starts in a fresh container, so dependencies installed in one step are not available in the next.
- **Kafka address only reachable from within the cluster** — the `.svc.cluster.local` bootstrap address works because Tekton tasks run as pods inside OpenShift.
