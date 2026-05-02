# Grafana dashboard (Phase 3 optional visualization)

This folder holds a **provisioned dashboard** that reads PostgreSQL tables for
the full pipeline **as stored in the database**: Phase 2 (Spark) and Phase 2.5
(forecast / anomalies / hourly series). Phase 1 (Kafka) is summarized in the
dashboard text but not queryable from Postgres.

**Phase 2 tables:** `event_count_by_location`, `event_type_distribution`,
`severity_trend`, `vaccination_coverage` (Change Order CO-2026-01).

**Phase 2.5 tables:** `forecast_model_runs`, `admission_forecast`,
`forecast_anomalies`, `hourly_admissions_by_location`.

Kubernetes manifests live in **`../k8s/grafana.yaml`**.

## Prerequisites

1. **PostgreSQL** is running (`k8s/postgres.yaml` applied).
2. At least **one successful Spark job** (Phase 2 tables) and, for the bottom
   section, a **Phase 2.5** run (`phase25/seed.py`, forecast, anomaly) so those
   tables contain rows (see `spark/README.md`, `phase25/README.md`).

## Deploy on OpenShift

From the repo root (replace namespace):

```bash
oc apply -f k8s/grafana.yaml -n <your-namespace>
oc get pods -l app=grafana -n <your-namespace>
```

Expose the UI (pick one):

```bash
oc expose svc/grafana-service -n <your-namespace>
# or port-forward for testing:
oc port-forward svc/grafana-service 3000:3000 -n <your-namespace>
```

Open **http://localhost:3000** (port-forward) or the Route URL. Log in:

- **User:** `admin`
- **Password:** value of `grafana-admin-secret` → key `admin-password`  
  (default in manifest is `changeme-grafana-admin` — **change it** before sharing.)

The datasource **“Epidemic PostgreSQL”** and dashboard **“Epidemic Engine”** are auto-loaded from ConfigMaps.

## Gradescope / Q7 evidence

1. Screenshot of the dashboard with **non-empty** tables after Spark (and
   Phase 2.5 if you show those panels).
2. Paste paths: `k8s/grafana.yaml`, `grafana/dashboards/epidemic-analytics.json`.
3. One sentence: data source is `postgres-service:5432`, database `epidemic`, same credentials pattern as the Spark job.

## Troubleshooting

| Symptom | What to check |
|---------|----------------|
| Datasource red / connection failed | `postgres-service` DNS from Grafana pod; namespace; password matches `postgres-secret`. |
| Empty tables | Run Spark job; confirm `SELECT MAX(computed_at) …` returns a row in `psql`. |
| Grafana pod CrashLoop | OpenShift **restricted** SCC vs Grafana user; try `oc adm policy` / consult course staff if UID issues persist. |
