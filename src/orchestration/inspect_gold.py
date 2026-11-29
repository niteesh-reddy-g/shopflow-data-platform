import sys

from transformation.common.spark import create_spark_session
from transformation.gold.snapshot import GOLD_TABLES, GoldSnapshots


def main():
    if len(sys.argv) != 2:
        raise SystemExit("Usage: inspect_gold.py <run_id>")

    run_id = int(sys.argv[1])
    snapshots = GoldSnapshots.default()
    spark = create_spark_session("InspectGoldSchemas")

    try:
        for table in GOLD_TABLES:
            print(f"\n{'=' * 60}")
            print(f"TABLE: {table}")
            print("=" * 60)

            df = snapshots.read(spark, run_id, table)
            df.printSchema()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
