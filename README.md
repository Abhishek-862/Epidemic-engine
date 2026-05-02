# Team 09 — Epidemic Engine

**DS-551 Data Engineering at Scale — Spring 2026**

---

## Project overview

The Epidemic Engine is a cloud-native data platform that processes synthetic
epidemiological events. Raw events land in Kafka, are validated and enriched by
a Tekton pipeline (Phase 1), aggregated by a Spark batch job (Phase 2), stored
in PostgreSQL, and extended with Phase 2.5/3 quality and visualization
artifacts.

---

## Team members

- Abdul Majid — Pipeline implementation, Kafka integration
- Jiasong Huang — Validation logic, testing
- Abdul Rafay — Enrichment and routing, deployment
- Abhishek Sharma — Architecture design, documentation

---

## Architecture (high level)

```
Event Generator
      |
      v
ds551-s26.team09.raw   (Kafka)
      |
      v
[validate-events]  -->  ds551-s26.team09.validated
      |
      v
[route-and-enrich]  -->  ds551-s26.team09.symptom_reports
                      |  ds551-s26.team09.clinic_visits
                      |  ds551-s26.team09.hospital_admissions
                      |  ds551-s26.team09.vaccination_records   (CO-2026-01)
      |
      v
[Spark batch Job]  -->  PostgreSQL (analytics + vaccination_coverage)
      |
      v
Phase 3:  notebooks/  ·  data_quality/monitor.py  ·  docs/architecture.md
```

See **`docs/architecture.md`** for the authoritative diagram, topic names,
table schemas, and **Change Order CO-2026-01** (`vaccination_record`) handling.

---

## Quick start

Course requirements live in **`INSTRUCTIONS.md`** (do not edit). Change order
for the new event type: **`CHANGE-ORDER-CO-2026-01.md`**.

### Phase 1 — Tekton

```bash
oc apply -f tekton/tasks.yaml -n <your-namespace>
oc apply -f tekton/pipeline.yaml -n <your-namespace>
oc apply -f tekton/pipelinerun.yaml -n <your-namespace>
oc get pipelinerun -n <your-namespace>
```

Details: **`tekton/README.md`**.

### Phase 2 — Spark + PostgreSQL

```bash
oc apply -f k8s/postgres.yaml -n <your-namespace>
oc apply -f k8s/spark-job.yaml -n <your-namespace>
```

Details: **`spark/README.md`**.

### Phase 3 evidence (Gradescope)

| Deliverable | Where to look |
|-------------|----------------|
| Mandatory notebook (Category C) | **`notebooks/analysis.ipynb`** · **`notebooks/README.md`** |
| Data quality monitoring (Category D) | **`data_quality/monitor.py`** · **`data_quality/README.md`** |
| Final architecture text (Q9) | **`docs/architecture.md`** |
| Change order Q10 | Validator + routing in **`tekton/tasks.yaml`**; Spark in **`spark/analytics.py`**; doc section in **`docs/architecture.md`** |

### Phase 2.5 (optional extension)

Local POC and design docs: **`phase25/`** · **`PHASE25-INSTRUCTIONS.md`**.

---

## Repository structure

```text
├── CHANGE-ORDER-CO-2026-01.md   # vaccination_record change order
├── INSTRUCTIONS.md              # course staff (read-only)
├── README.md                    # this file
├── data_quality/                # Phase 3 Category D monitor
├── docs/                        # architecture, tips, genai log
├── k8s/                         # postgres + spark job manifests
├── notebooks/                   # Phase 3 Category C Jupyter
├── phase25/                     # Phase 2.5 POCs (forecast, anomaly, etc.)
├── spark/                       # PySpark analytics + schema
└── tekton/                      # Phase 1 pipeline
```

---

## Phase status (working checklist)

### Architecture plan

- [x] Database choice documented
- [x] Planned analytics described
- [x] Team roles assigned

### Phase 1: Tekton pipeline

- [x] `validate-events` and `route-and-enrich` tasks
- [x] `vaccination_record` path (Change Order CO-2026-01)
- [x] `tekton/README.md`

### Phase 2: Spark analytics

- [x] PostgreSQL deployment (`k8s/postgres.yaml`)
- [x] PySpark job (`spark/analytics.py`, `k8s/spark-job.yaml`)
- [x] Analytics 1–3 + vaccination coverage (Analytic 4)
- [x] `spark/README.md`

### Phase 3 (integration + rubric)

- [ ] End-to-end cluster evidence (Gradescope Q2) — screenshots / `oc` output
- [x] Mandatory visualization — `notebooks/analysis.ipynb`
- [x] Data quality monitoring — `data_quality/monitor.py`
- [ ] Video presentation link (Q8)
- [x] Architecture doc maintained — `docs/architecture.md`

---

## Documentation index

| Doc | Purpose |
|-----|---------|
| `INSTRUCTIONS.md` | Staff requirements |
| `docs/architecture.md` | Full system + CO-2026-01 |
| `docs/genai-usage.md` | AI assistance disclosure |
| `tekton/README.md` | Phase 1 deploy & verify |
| `spark/README.md` | Phase 2 deploy & verify |
| `PHASE25-INSTRUCTIONS.md` | Phase 2.5 assignment |
| `data_quality/README.md` | How to run the quality monitor |
| `notebooks/README.md` | How to run Jupyter visualizations |
