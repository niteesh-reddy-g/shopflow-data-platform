#!/usr/bin/env bash
# End-to-end: Bronze -> Silver -> Gold -> ClickHouse
set -euo pipefail
cd "$(dirname "$0")"
set -a; source .env; set +a
export PATH="$JAVA_HOME/bin:$PWD/.venv/bin:$PATH"
python src/orchestration/ingestion.py
python src/orchestration/run_transformations.py
python src/warehouse/load_clickhouse.py
