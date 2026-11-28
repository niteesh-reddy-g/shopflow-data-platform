import subprocess
import sys
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[2]

SILVER_JOB = (
    PROJECT_ROOT / "src" / "transformation" / "silver"
    / "transform_olist_silver.py"
)

GOLD_JOB = (
    PROJECT_ROOT / "src" / "transformation" / "gold" / "main.py"
)


def main():
    print("Starting Silver transformation...", flush=True)

    subprocess.run(
        [sys.executable, str(SILVER_JOB)],
        cwd=PROJECT_ROOT,
        check=True
    )

    print("Silver transformation completed.", flush=True)
    print("Starting Gold transformation...", flush=True)

    subprocess.run(
        [sys.executable, str(GOLD_JOB)],
        cwd=PROJECT_ROOT,
        check=True
    )

    print("Gold transformation completed successfully.", flush=True)


if __name__ == "__main__":
    main()