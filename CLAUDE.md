# ShopFlow Data Platform

Olist e-commerce batch pipeline (medallion): CSV → Bronze (MinIO) → Silver (Spark) → Gold star schema (Spark) → ClickHouse. Run metadata lives in Postgres.

## Layout
- `src/ingestion/ingest_olist.py` — CSVs → MinIO `bronze/olist/batch_id=<ts>/`, logs batch in Postgres
- `src/transformation/silver/` — typed, deduped parquet
- `src/transformation/gold/` — `dimensions/`, `facts/`, `quality.py`; `main.py` writes `gold/runs/run_id=<n>/<table>`
- `src/transformation/common/` — Spark/S3A session, paths, schemas, Postgres helpers
- `src/warehouse/load_clickhouse.py` — latest successful Gold run → ClickHouse
- `src/orchestration/` — `ingestion.py`, `run_transformations.py` (Silver then Gold)
- DDL: `infrastructure/postgres/init/`, `sql/clickhouse/schema.sql`

## Run (repo root)
- Use `.venv` (Python 3.12). Spark needs Java 21: `JAVA_HOME=~/.local/jdk/jdk-*` (no system Java).
- `PYTHONPATH=src` (imports are `transformation.*`).
- Config via env vars (`.env`, gitignored): `MINIO_ENDPOINT/ACCESS_KEY/SECRET_KEY`, `BUCKET`, `PG_*`, `CH_*`. Credentials/ports in `docker-compose.yml` (host: Postgres 5433, MinIO 9000/9001, ClickHouse 8123).
- Order: `orchestration/ingestion.py` → `orchestration/run_transformations.py` → `warehouse/load_clickhouse.py`.

## Known setup gaps
- `gold_batch_runs` is used but not in `001_metadata_schema.sql`.
- Postgres init dir isn't mounted in compose; ClickHouse schema and MinIO bucket `shopflow` aren't auto-created.
- Compose builds `Dockerfile` but file is `dockerfile`.
- `minio/minio:latest` is not pullable from Docker Hub.

## Rules
- Do only what's asked; ask before editing tracked files, starting containers, or running the pipeline.
- Never commit `.env` or secrets.

## Agent skills

### Issue tracker

Issues live in GitHub Issues (`niteesh-reddy-g/shopflow-data-platform`) via the `gh` CLI. See `docs/agents/issue-tracker.md`.

### Triage labels

Default vocabulary: `needs-triage`, `needs-info`, `ready-for-agent`, `ready-for-human`, `wontfix`. See `docs/agents/triage-labels.md`.

### Domain docs

Single-context: root `GLOSSARY.md` and `docs/adr/`. See `docs/agents/domain.md`.
