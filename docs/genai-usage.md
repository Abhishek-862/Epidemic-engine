# GenAI Usage Documentation

---

## AI Tools Used

- **Claude (Anthropic)** — used via Claude Code CLI for Phase 1 implementation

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

**What AI got wrong / required correction:**
- The initial `is_iso8601()` function only handled a fixed list of timestamp formats and rejected all real events from the generator (`2026-03-23T00:00:53.438826+00:00`). We identified this by reading the WARNING logs from the validate-events task and corrected it using `datetime.fromisoformat()`
- AI suggested resource limits of `500m CPU / 512Mi memory` per step, but the Tekton init containers (injected by the platform) use the namespace LimitRange defaults (`1 CPU / 4Gi memory`), causing repeated `ExceededResourceQuota` failures. Resolving this required freeing memory in the namespace by scaling down unused deployments from a prior assignment
- AI initially used a fixed consumer group ID (`validate-events-team09`), which caused 0 events to be processed on subsequent runs because Kafka had already committed offsets for that group. Switching to `group_id=None` fixed this

**Example prompts that worked well:**
- "Walk me through step by step as team 09 for phase 1 only"
- "The taskrun shows ExceededResourceQuota — how do I fix it?"
- "validate-events logs show valid=0 invalid=30 with 'unparseable timestamp' — what's wrong?"

### Later Phases

[Add later project-phase AI usage here as those phases are released]

---

## Reflection

AI tools accelerated the boilerplate setup (YAML structure, Kafka client code) significantly. However, the real debugging work — reading pod logs, checking resource quotas, inspecting Kafka topic offsets — required understanding the actual error output and reasoning about the system. AI suggestions needed to be verified against actual cluster behavior; several were wrong on the first attempt. The value was in fast iteration: AI produced a starting point, we ran it, read the errors, and fed them back for correction.
