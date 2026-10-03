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
    validate_unique_key,
    write_gold_table,
)


GOLD_TABLE_PATH = gold_dimension_path("dim_customer")


# ============================================================
# Prepare incoming customer data
# ============================================================

def prepare_customers(
    df: DataFrame,
    valid_from_timestamp: datetime,
) -> DataFrame:

    # Hash of attributes tracked for SCD2
    df = add_hash_key(
        df,
        "hashdiff",
        "customer_unique_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state",
    )

    # Deterministic key for this customer version
    df = add_hash_key(
        df,
        "customer_key",
        "customer_id",
        "hashdiff",
    )

    return (
        df
        .select(
            "customer_key",
            "customer_id",
            "customer_unique_id",
            "customer_zip_code_prefix",
            "customer_city",
            "customer_state",
            "hashdiff",
        )
        .withColumn(
            "valid_from",
            lit(valid_from_timestamp),
        )
        .withColumn(
            "valid_to",
            lit(None).cast("timestamp"),
        )
        .withColumn(
            "is_current",
            lit(True),
        )
    )


# ============================================================
# SCD2 processing
# ============================================================

def process_scd2(
    current_dim: DataFrame,
    incoming: DataFrame,
    batch_timestamp: datetime,
) -> DataFrame:

    current = current_dim.alias("current")
    incoming_df = incoming.alias("incoming")

    # --------------------------------------------------------
    # Find current records whose attributes changed
    # --------------------------------------------------------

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
            & (
                col("current.hashdiff")
                != col("incoming.hashdiff")
            )
        )
        .select("current.*")
    )

    # --------------------------------------------------------
    # Expire changed records
    # --------------------------------------------------------

    expired = (
        changed
        .withColumn(
            "valid_to",
            lit(batch_timestamp),
        )
        .withColumn(
            "is_current",
            lit(False),
        )
    )

    # --------------------------------------------------------
    # Current records only
    # --------------------------------------------------------

    current_records = (
        current_dim
        .where(col("is_current"))
    )

    # --------------------------------------------------------
    # Find completely new customers
    # --------------------------------------------------------

    new_customers = (
        incoming_df
        .join(
            current_records.alias("current"),
            col("incoming.customer_id")
            == col("current.customer_id"),
            "left_anti",
        )
    )

    # --------------------------------------------------------
    # Find new versions of changed customers
    # --------------------------------------------------------

    changed_new_versions = (
        incoming_df
        .join(
            current_records.alias("current"),
            col("incoming.customer_id")
            == col("current.customer_id"),
            "inner",
        )
        .where(
            col("incoming.hashdiff")
            != col("current.hashdiff")
        )
        .select("incoming.*")
    )

    # --------------------------------------------------------
    # Prepare new/current versions
    #
    # For subsequent versions, valid_from is the batch
    # timestamp when the change was detected.
    # --------------------------------------------------------

    new_versions = (
        new_customers
        .unionByName(changed_new_versions)
        .withColumn(
            "valid_from",
            lit(batch_timestamp),
        )
        .withColumn(
            "valid_to",
            lit(None).cast("timestamp"),
        )
        .withColumn(
            "is_current",
            lit(True),
        )
    )

    # --------------------------------------------------------
    # Keep:
    #   - unchanged current records
    #   - all historical records
    #
    # Remove only the current versions that changed.
    # --------------------------------------------------------

    changed_customer_ids = (
        changed
        .select("customer_id")
        .distinct()
    )

    unchanged_and_historical = (
        current_dim.alias("dim")
        .join(
            changed_customer_ids.alias("changed"),
            (
                (col("dim.customer_id")
                 == col("changed.customer_id"))
                &
                col("dim.is_current")
            ),
            "left_anti",
        )
    )

    # --------------------------------------------------------
    # Final dimension
    # --------------------------------------------------------

    return (
        unchanged_and_historical
        .unionByName(expired)
        .unionByName(new_versions)
    )


# ============================================================
# Build dimension
# ============================================================

def build_dim_customer(
    spark: SparkSession,
    batch_id: str,
) -> None:

    batch_timestamp = batch_id_to_timestamp(batch_id)

    # --------------------------------------------------------
    # Read Silver customers
    # --------------------------------------------------------

    silver_df = read_silver(
        spark,
        batch_id,
        "customers",
    )

    print(
        f"Incoming customer rows: "
        f"{silver_df.count()}"
    )

    # --------------------------------------------------------
    # Read Silver orders
    #
    # Customers do not contain a business timestamp.
    # We therefore derive the initial SCD2 valid_from
    # from the earliest order purchase timestamp.
    # --------------------------------------------------------

    orders_df = read_silver(
        spark,
        batch_id,
        "orders",
    )

    min_order_timestamp = (
        orders_df
        .selectExpr(
            """
            min(
                cast(order_purchase_timestamp as timestamp)
            ) as min_order_timestamp
            """
        )
        .first()["min_order_timestamp"]
    )

    if min_order_timestamp is None:
        raise ValueError(
            "Could not determine initial customer "
            "valid_from timestamp from orders."
        )

    print(
        f"Initial customer valid_from: "
        f"{min_order_timestamp}"
    )

    # --------------------------------------------------------
    # Prepare incoming records
    # --------------------------------------------------------

    incoming = prepare_customers(
        silver_df,
        min_order_timestamp,
    )

    # --------------------------------------------------------
    # Initial load
    # --------------------------------------------------------

    if not dimension_exists(
        spark,
        GOLD_TABLE_PATH,
    ):

        print(
            "dim_customer does not exist."
        )

        print(
            "Performing initial dimension load."
        )

        validate_unique_key(
            incoming,
            ["customer_key"],
        )

        write_gold_table(
            incoming,
            GOLD_TABLE_PATH,
        )

        print(
            "Initial dim_customer load completed."
        )

        return

    # --------------------------------------------------------
    # Existing dimension → SCD2
    # --------------------------------------------------------

    current_dim = read_dimension(
        spark,
        GOLD_TABLE_PATH,
    )

    final_dim = process_scd2(
        current_dim,
        incoming,
        batch_timestamp,
    )

    # Materialize before overwriting the source path.
    final_dim = final_dim.cache()
    final_dim.count()

    # --------------------------------------------------------
    # Validate
    # --------------------------------------------------------

    validate_unique_key(
        final_dim,
        ["customer_key"],
    )

    # --------------------------------------------------------
    # Write Gold
    # --------------------------------------------------------

    write_gold_table(
        final_dim,
        GOLD_TABLE_PATH,
    )

    final_dim.unpersist()

    print(
        "dim_customer SCD2 processing "
        "completed successfully."
    )


# ============================================================
# Standalone execution
#
# This can be removed later when gold/main.py becomes the
# single Gold orchestrator.
# ============================================================

def main():

    spark = create_spark_session(
        "ShopFlow-Gold-dim-customer"
    )

    try:

        batch_id = get_latest_successful_batch_id()

        if batch_id is None:
            raise ValueError(
                "No successful ingestion batch found."
            )

        print(
            f"Processing batch: {batch_id}"
        )

        build_dim_customer(
            spark,
            batch_id,
        )

    finally:

        spark.stop()

        print(
            "Spark session stopped."
        )


if __name__ == "__main__":
    main()