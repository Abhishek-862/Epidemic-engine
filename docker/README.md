# Docker — full local stack (Phase 1 → 2 → 2.5)

This Compose file runs **Kafka + Zookeeper**, **PostgreSQL**, a **raw-topic seed**,
a **local Phase 1** pipeline (same rules as `tekton/tasks.yaml`), the **PySpark**
Phase 2 job (`spark/analytics.py`), then **Phase 2.5** (`seed.py`, forecast,
anomaly) against the same Postgres.

## Requirements

- Docker Engine **24+** and Docker Compose **v2.24+** (for `service_completed_successfully`).
- **~4 GB** free disk for images (Confluent Kafka + Spark + Postgres + Python).
- Run commands from the **repository root** so volume paths resolve.

## One command (recommended)

From the **repository root**:

```bash
bash docker/run.sh
```

This runs `docker compose … up -d` (detached) and, if your Compose version supports it, **`docker compose wait phase25-poc`** so the process blocks until Phase 2.5 finishes.

### Why not `up --abort-on-container-exit`?

That flag stops **all** containers when **any** container exits. Your **init-schema** and **init-topics** jobs exit quickly after success, which would **tear down Kafka** before **seed-raw** runs. Always use **`up -d`** for this stack, then **wait** or **follow logs**.

```bash
docker compose -f docker/compose.yml up --build -d
docker compose -f docker/compose.yml logs -f seed-raw phase1 spark-analytics phase25-poc
```

- Long-running: **zookeeper**, **kafka**, **postgres**.
- One-shot order: **init-topics** ∥ **init-schema** → **seed-raw** → **phase1** → **spark-analytics** → **phase25-poc**.

First Spark run can take **several minutes** (image + pip + JVM).

## Tear down (delete data)

```bash
docker compose -f docker/compose.yml down -v
```

## Verify

**Postgres** (mapped to host **5433** to avoid clashing with a local Postgres on 5432):

```bash
docker compose -f docker/compose.yml exec postgres \
  psql -U epidemic -d epidemic -c "SELECT COUNT(*) FROM event_count_by_location;"
```

**Kafka** (from host, if you have `kafkacat`/`kcat`; broker on **localhost:9092**):

```bash
kcat -b localhost:9092 -L
```

## Scripts (mirrors Tekton / course flow)

| Script | Role |
|--------|------|
| `docker/scripts/seed_raw_kafka.py` | JSON events → `ds551-s26.team09.raw` |
| `docker/scripts/phase1_local.py` | validate → `…validated`, route → typed topics + enrichment |

Keep these aligned when you change `tekton/tasks.yaml`.

## Troubleshooting

| Issue | What to try |
|-------|-------------|
| `kafka` never healthy | Increase `start_period` / retries; ensure port **2181** and **9092** are free. |
| Spark `PYTHONPATH` / Py4J errors | Spark image layout can differ; check `/opt/spark/python/lib/` inside `apache/spark:3.5.0`. |
| Phase 2.5 Prophet install slow / fails | `forecast.py` falls back without Prophet; install may still take time. |
| `bind source path does not exist` | Run `docker compose` from the **repo root**, paths are `docker/compose.yml` relative (`..` = repo). |
