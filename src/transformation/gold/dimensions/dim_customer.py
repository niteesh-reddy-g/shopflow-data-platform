from datetime import datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, lit

from transformation.common.paths import gold_dimension_path
from transformation.common.database import get_latest_successful_batch_id
from transformation.common.spark import create_spark_session

from transformation.gold.common import (
    add_hash_key,
    batch_id_to_timestamp,
    dimension_exists,
    read_dimension,
    read_silver,
)

GOLD_TABLE_PATH = gold_dimension_path("dim_customer")


def prepare_customers(
    df: DataFrame,
    valid_from_timestamp: datetime,
) -> DataFrame:

    df = add_hash_key(
        df,
        "hashdiff",
        "customer_unique_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state",
    )

    df = add_hash_key(
        df,
        "customer_key",
        "customer_id",
        "hashdiff",
    )

    return (
        df.select(
            "customer_key",
            "customer_id",
            "customer_unique_id",
            "customer_zip_code_prefix",
            "customer_city",
            "customer_state",
            "hashdiff",
        )
        .withColumn("valid_from", lit(valid_from_timestamp))
        .withColumn("valid_to", lit(None).cast("timestamp"))
        .withColumn("is_current", lit(True))
    )


def process_scd2(
    current_dim: DataFrame,
    incoming: DataFrame,
    batch_timestamp: datetime,
) -> DataFrame:

    current = current_dim.alias("current")
    incoming_df = incoming.alias("incoming")

    changed = (
        current
        .join(
            incoming_df,
            col("current.customer_id")
            == col("incoming.customer_id"),
            "inner",
        )
        .where(
            col("current.is_current")
            & (col("current.hashdiff") != col("incoming.hashdiff"))
        )
        .select("current.*")
    )

    expired = (
        changed
        .withColumn("valid_to", lit(batch_timestamp))
        .withColumn("is_current", lit(False))
    )

    current_records = current_dim.where(col("is_current"))

    new_customers = (
        incoming_df
        .join(
            current_records.alias("current"),
            col("incoming.customer_id")
            == col("current.customer_id"),
            "left_anti",
        )
    )

    changed_new_versions = (
        incoming_df
        .join(
            current_records.alias("current"),
            col("incoming.customer_id")
            == col("current.customer_id"),
            "inner",
        )
        .where(
            col("incoming.hashdiff") != col("current.hashdiff")
        )
        .select("incoming.*")
    )

    new_versions = (
        new_customers
        .unionByName(changed_new_versions)
        .withColumn("valid_from", lit(batch_timestamp))
        .withColumn("valid_to", lit(None).cast("timestamp"))
        .withColumn("is_current", lit(True))
    )

    changed_customer_ids = changed.select("customer_id").distinct()

    unchanged_and_historical = (
        current_dim.alias("dim")
        .join(
            changed_customer_ids.alias("changed"),
            (
                (col("dim.customer_id") == col("changed.customer_id"))
                & col("dim.is_current")
            ),
            "left_anti",
        )
    )

    return (
        unchanged_and_historical
        .unionByName(expired)
        .unionByName(new_versions)
    )


def build_dim_customer(
    spark: SparkSession,
    batch_id: str,
) -> DataFrame:

    batch_timestamp = batch_id_to_timestamp(batch_id)

    customers_df = read_silver(spark, batch_id, "customers")
    orders_df = read_silver(spark, batch_id, "orders")

    print(f"Incoming customer rows: {customers_df.count()}")

    min_order_timestamp = (
        orders_df
        .selectExpr(
            "min(cast(order_purchase_timestamp as timestamp)) "
            "as min_order_timestamp"
        )
        .first()["min_order_timestamp"]
    )

    if min_order_timestamp is None:
        raise ValueError(
            "Could not determine initial customer valid_from "
            "timestamp from orders."
        )

    incoming = prepare_customers(
        customers_df,
        min_order_timestamp,
    )

    if not dimension_exists(spark, GOLD_TABLE_PATH):
        print("Building initial dim_customer DataFrame.")
        result = incoming
    else:
        current_dim = read_dimension(spark, GOLD_TABLE_PATH)

        result = process_scd2(
            current_dim,
            incoming,
            batch_timestamp,
        )

    # Materialize the result before main.py publishes it.
    # This is important because the result may depend on the
    # existing Gold path that will eventually be overwritten.
    result = result.cache()
    result.count()

    return result


def main():
    # Optional standalone test. This builds the DataFrame but
    # deliberately does not publish it to Gold.
    spark = create_spark_session("ShopFlow-Gold-dim-customer")

    try:
        batch_id = get_latest_successful_batch_id()

        if batch_id is None:
            raise ValueError("No successful ingestion batch found.")

        df = build_dim_customer(spark, batch_id)
        df.printSchema()
        print(f"Prepared customer dimension rows: {df.count()}")
        df.unpersist()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
