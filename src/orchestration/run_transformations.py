import os
import subprocess
import sys
from pathlib import Path

from transformation.common.database import get_latest_successful_batch_id

PROJECT_ROOT = Path(__file__).resolve().parents[2]

SILVER_JOB = (
    PROJECT_ROOT / "src" / "transformation" / "silver"
    / "transform_olist_silver.py"
)

GOLD_JOB = (
    PROJECT_ROOT / "src" / "transformation" / "gold" / "main.py"
)


def main():
    # Resolve the batch once so Silver and Gold process the same one,
    # even if an ingestion finishes between them.
    batch_id = get_latest_successful_batch_id()

    if batch_id is None:
        raise SystemExit("No successful ingestion batch found.")

    env = {**os.environ, "SHOPFLOW_BATCH_ID": batch_id}

    print(f"Batch: {batch_id}", flush=True)
    print("Starting Silver transformation...", flush=True)

    subprocess.run(
        [sys.executable, str(SILVER_JOB)],
        cwd=PROJECT_ROOT,
        env=env,
        check=True
    )

    print("Silver transformation completed.", flush=True)
    print("Starting Gold transformation...", flush=True)

    subprocess.run(
        [sys.executable, str(GOLD_JOB)],
        cwd=PROJECT_ROOT,
        env=env,
        check=True
    )

    print("Gold transformation completed successfully.", flush=True)


if __name__ == "__main__":
    main()
