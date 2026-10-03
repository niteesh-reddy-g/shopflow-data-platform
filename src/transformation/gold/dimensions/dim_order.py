from pyspark.sql import DataFrame, SparkSession

from transformation.common.paths import gold_dimension_path
from transformation.common.database import get_latest_successful_batch_id
from transformation.common.spark import create_spark_session

from transformation.gold.common import (
    add_hash_key,
    read_silver,
    validate_unique_key,
    write_gold_table,
)


GOLD_TABLE_PATH = gold_dimension_path("dim_order")


def build_dim_order(df: DataFrame) -> DataFrame:

    df = add_hash_key(
        df,
        "order_key",
        "order_id",
    )

    return (
        df.select(
            "order_key",
            "order_id",
            "customer_id",
            "order_status",
            "order_purchase_timestamp",
            "order_approved_at",
            "order_delivered_carrier_date",
            "order_delivered_customer_date",
            "order_estimated_delivery_date",
        )
    )


def build_order_dimension(
    spark: SparkSession,
    batch_id: str,
) -> DataFrame:

    silver_df = read_silver(
        spark,
        batch_id,
        "orders",
    )

    print(f"Silver order rows: {silver_df.count()}")

    dim_order = build_dim_order(
        silver_df
    )

    validate_unique_key(
        dim_order,
        ["order_key"],
    )

    write_gold_table(
        dim_order,
        GOLD_TABLE_PATH,
    )

    print("dim_order processing completed successfully.")

    return dim_order


def main():

    spark = create_spark_session(
        "ShopFlow-Gold-dim-order"
    )

    try:

        batch_id = get_latest_successful_batch_id()

        if batch_id is None:
            raise ValueError(
                "No successful Olist ingestion batch found."
            )

        print(f"Processing batch: {batch_id}")

        build_order_dimension(
            spark,
            batch_id,
        )

    finally:

        spark.stop()
        print("Spark session stopped.")


if __name__ == "__main__":
    main()