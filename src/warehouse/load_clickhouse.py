
import os

import clickhouse_connect
from pyspark.sql.functions import lit

from transformation.common.database import (
    get_latest_successful_gold_run,
    stage_run,
)
from transformation.common.spark import create_spark_session
from transformation.gold.snapshot import GOLD_TABLES, GoldSnapshots


def get_latest_successful_run():
    """Retrieve the latest successful Gold run from PostgreSQL."""

    latest = get_latest_successful_gold_run()

    if latest is None:
        raise RuntimeError("No successful Gold run found.")

    return latest


def create_clickhouse_client():
    """Create a ClickHouse HTTP client."""

    return clickhouse_connect.get_client(
        host=os.environ["CH_HOST"],
        port=int(os.environ.get("CH_PORT", "8123")),
        username=os.environ["CH_USER"],
        password=os.environ["CH_PASSWORD"],
        database=os.environ["CH_DATABASE"],
    )


def load_table(spark, client, table_name, run_id):
    """Load one Gold Parquet table into ClickHouse."""

    snapshots = GoldSnapshots.default()

    print(f"\nLoading {table_name}", flush=True)
    print(f"Gold source: {snapshots.path(run_id, table_name)}", flush=True)

    df = snapshots.read(spark, run_id, table_name)

    # Add snapshot lineage to every row.
    df = df.withColumn("run_id", lit(run_id))

    # Ensure the ClickHouse column order matches the DataFrame.
    columns = ["run_id"] + [
        column for column in df.columns
        if column != "run_id"
    ]
    df = df.select(*columns)

    source_count = df.count()

    # Remove an earlier partial or complete load of this same snapshot.
    # mutations_sync=1 waits for the deletion to finish.
    client.command(
        f"""
        ALTER TABLE {table_name}
        DELETE WHERE run_id = {int(run_id)}
        SETTINGS mutations_sync = 1
        """
    )

    if source_count > 0:
        pandas_df = df.toPandas()

        client.insert_df(
            table_name,
            pandas_df,
            database=os.environ["CH_DATABASE"],
        )

    target_count = client.query(
        f"""
        SELECT count()
        FROM {table_name}
        WHERE run_id = {int(run_id)}
        """
    ).result_rows[0][0]

    print(f"Gold rows:       {source_count}", flush=True)
    print(f"ClickHouse rows: {target_count}", flush=True)

    if source_count != target_count:
        raise RuntimeError(
            f"Row count mismatch for {table_name}: "
            f"Gold={source_count}, ClickHouse={target_count}"
        )

    print(f"{table_name} loaded and validated.", flush=True)

    return source_count


def main():
    run_id, batch_id = get_latest_successful_run()

    print("=" * 60)
    print("ShopFlow Gold -> ClickHouse")
    print(f"Run ID:   {run_id}")
    print(f"Batch ID: {batch_id}")
    print("=" * 60, flush=True)

    spark = None
    client = None

    try:
        with stage_run("WAREHOUSE_LOAD", batch_id, run_id) as stage:
            spark = create_spark_session("ShopFlow_ClickHouse_Loader")
            client = create_clickhouse_client()

            client.command("SELECT 1")

            total_rows = 0

            for table_name in GOLD_TABLES:
                total_rows += load_table(
                    spark,
                    client,
                    table_name,
                    run_id,
                )

            stage.records_processed = total_rows

        print("\n" + "=" * 60)
        print("CLICKHOUSE LOAD COMPLETED SUCCESSFULLY")
        print(f"Run ID: {run_id}")
        print(f"Total rows loaded: {total_rows}")
        print("=" * 60, flush=True)

    finally:
        if client is not None:
            client.close()

        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    main()
