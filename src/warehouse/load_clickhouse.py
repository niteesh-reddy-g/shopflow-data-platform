
import os

import clickhouse_connect
import psycopg
from pyspark.sql.functions import lit

from transformation.common.spark import create_spark_session


TABLES = [
    "dim_customer",
    "dim_date",
    "dim_order",
    "dim_payment_type",
    "dim_product",
    "dim_review",
    "dim_seller",
    "fact_payments",
    "fact_reviews",
    "fact_sales",
]


def get_latest_successful_run():
    """Retrieve the latest successful Gold run from PostgreSQL."""

    with psycopg.connect(
        host=os.environ["PG_HOST"],
        port=os.environ.get("PG_PORT", "5432"),
        dbname=os.environ["PG_DB"],
        user=os.environ["PG_USER"],
        password=os.environ["PG_PASSWORD"],
    ) as conn:

        row = conn.execute(
            """
            SELECT run_id, batch_id
            FROM gold_batch_runs
            WHERE status = 'SUCCESS'
              AND completed_at IS NOT NULL
            ORDER BY completed_at DESC, run_id DESC
            LIMIT 1
            """
        ).fetchone()

    if row is None:
        raise RuntimeError("No successful Gold run found.")

    return row[0], row[1]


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

    gold_path = (
        f"s3a://shopflow/gold/runs/"
        f"run_id={run_id}/{table_name}"
    )

    print(f"\nLoading {table_name}", flush=True)
    print(f"Gold source: {gold_path}", flush=True)

    df = spark.read.parquet(gold_path)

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
        spark = create_spark_session("ShopFlow_ClickHouse_Loader")
        client = create_clickhouse_client()

        client.command("SELECT 1")

        total_rows = 0

        for table_name in TABLES:
            total_rows += load_table(
                spark,
                client,
                table_name,
                run_id,
            )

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
