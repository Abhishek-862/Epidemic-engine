# Notebooks (Phase 3 · Category C — mandatory visualization)

## `analysis.ipynb`

Jupyter notebook that queries PostgreSQL for the latest Phase 2 analytics
runs and builds visualizations (including vaccination coverage from Change
Order CO-2026-01).

### Run

1. Ensure the database has been populated (run the Phase 2 Kubernetes Job or
   seed data per `spark/README.md`).
2. Install notebook dependencies (e.g. `pandas`, `matplotlib`, `psycopg2-binary`,
   `jupyter`).
3. From this directory:

   ```bash
   jupyter notebook analysis.ipynb
   ```

4. Set connection parameters in the notebook to match your environment
   (local port-forward or in-cluster service DNS).

For Gradescope **Q5**, paste the GitHub path to this notebook and briefly
describe each chart (what table it reads and what decision it supports).
