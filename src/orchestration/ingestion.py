import subprocess
import sys
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[2]
INGESTION_JOB = PROJECT_ROOT / "src" / "ingestion" / "ingest_olist.py"


def main():
    print("Starting Bronze ingestion...", flush=True)

    subprocess.run(
        [sys.executable, str(INGESTION_JOB)],
        cwd=PROJECT_ROOT,
        check=True
    )

    print("Bronze ingestion completed successfully.", flush=True)


if __name__ == "__main__":
    main()