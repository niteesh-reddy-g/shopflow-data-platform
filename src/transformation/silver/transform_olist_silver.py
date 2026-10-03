from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col,
    try_to_timestamp,
    when,
    count,
    first,
    avg,
    lit
)
import os
import psycopg

from transformation.common.schemas import (
    orders_schema,
    customers_schema,
    order_items_schema,
    order_payments_schema,
    order_reviews_schema,
    products_schema,
    sellers_schema,
    geolocation_schema,
    category_translation_schema,
)

from transformation.common.paths import bronze_path, silver_path
from transformation.common.spark import create_spark_session
from transformation.common.database import get_latest_successful_batch_id


# ============================================================
# Dataset configuration
# ============================================================

DATASETS = {

    "orders": {
        "filename": "olist_orders_dataset.csv",
        "schema": orders_schema,
        "primary_key": ["order_id"],
        "timestamp_columns": [
            "order_purchase_timestamp",
            "order_approved_at",
            "order_delivered_carrier_date",
            "order_delivered_customer_date",
            "order_estimated_delivery_date",
        ],
    },

    "customers": {
        "filename": "olist_customers_dataset.csv",
        "schema": customers_schema,
        "primary_key": ["customer_id"],
        "timestamp_columns": [],
    },

    "order_items": {
        "filename": "olist_order_items_dataset.csv",
        "schema": order_items_schema,
        "primary_key": [
            "order_id",
            "order_item_id",
        ],
        "timestamp_columns": [
            "shipping_limit_date",
        ],
    },

    "order_payments": {
        "filename": "olist_order_payments_dataset.csv",
        "schema": order_payments_schema,
        "primary_key": [
            "order_id",
            "payment_sequential",
        ],
        "timestamp_columns": [],
    },

    "order_reviews": {
        "filename": "olist_order_reviews_dataset.csv",
        "schema": order_reviews_schema,
        "primary_key": [
            "review_id",
            "order_id",
        ],
        "timestamp_columns": [
            "review_creation_date",
            "review_answer_timestamp",
        ],
    },

    "products": {
        "filename": "olist_products_dataset.csv",
        "schema": products_schema,
        "primary_key": ["product_id"],
        "timestamp_columns": [],
    },

    "sellers": {
        "filename": "olist_sellers_dataset.csv",
        "schema": sellers_schema,
        "primary_key": ["seller_id"],
        "timestamp_columns": [],
    },

    "geolocation": {
        "filename": "olist_geolocation_dataset.csv",
        "schema": geolocation_schema,
        "primary_key": [
            "geolocation_zip_code_prefix"
        ],
        "timestamp_columns": [],
    },

    "category_translation": {
        "filename": "product_category_name_translation.csv",
        "schema": category_translation_schema,
        "primary_key": [
            "product_category_name"
        ],
        "timestamp_columns": [],
    },
}


# ============================================================
# Dataset-specific transformations
# ============================================================

def transform_geolocation(df: DataFrame) -> DataFrame:
    """
    Raw geolocation contains multiple records per ZIP prefix.
    Aggregate to one record per ZIP prefix.
    """

    return (
        df
        .groupBy("geolocation_zip_code_prefix")
        .agg(
            avg("geolocation_lat").alias(
                "geolocation_lat"
            ),
            avg("geolocation_lng").alias(
                "geolocation_lng"
            ),
            first(
                "geolocation_city",
                ignorenulls=True,
            ).alias("geolocation_city"),
            first(
                "geolocation_state",
                ignorenulls=True,
            ).alias("geolocation_state"),
        )
    )


# ============================================================
# Transformations
# ============================================================

def type_cast_timestamps(
    df: DataFrame,
    timestamp_columns: list[str],
) -> DataFrame:

    for column_name in timestamp_columns:

        df = df.withColumn(
            column_name,
            try_to_timestamp(
                col(column_name),
                lit("yyyy-MM-dd HH:mm:ss"),
            ),
        )

    return df


# ============================================================
# Data quality validation
# ============================================================

def validate_dataframe(
    df: DataFrame,
    primary_key_columns: list[str],
) -> int:

    row_count = df.count()

    print(f"Row count: {row_count}")

    # --------------------------------------------------------
    # Null counts
    # --------------------------------------------------------

    null_counts = df.select([
        count(
            when(
                col(column_name).isNull(),
                column_name,
            )
        ).alias(column_name)
        for column_name in df.columns
    ])

    null_counts.show()

    # --------------------------------------------------------
    # Duplicate primary keys
    # --------------------------------------------------------

    duplicates = (
        df
        .groupBy(*primary_key_columns)
        .count()
        .filter(col("count") > 1)
        .count()
    )

    print(
        "Duplicate primary keys:",
        duplicates,
    )

    if duplicates > 0:
        raise ValueError(
            "Data quality check failed: "
            f"duplicate primary key found in "
            f"{primary_key_columns}"
        )

    return row_count


# ============================================================
# I/O
# ============================================================

def write_silver(
    df: DataFrame,
    path: str,
) -> None:

    (
        df.write
        .mode("overwrite")
        .parquet(path)
    )


def read_bronze(
    spark: SparkSession,
    path: str,
    schema,
) -> DataFrame:

    return (
        spark.read
        .option("header", "true")
        .option("multiLine", "true")
        .option("quote", '"')
        .option("escape", '"')
        .schema(schema)
        .csv(path)
    )


# ============================================================
# Dataset processing
# ============================================================

def process_dataset(
    spark: SparkSession,
    batch_id: str,
    dataset_name: str,
    config: dict,
) -> None:

    source_path = bronze_path(
        batch_id,
        dataset_name,
        config["filename"],
    )

    target_path = silver_path(
        batch_id,
        dataset_name,
    )

    print(
        f"\nProcessing dataset: "
        f"{dataset_name}"
    )

    print(f"Source: {source_path}")
    print(f"Target: {target_path}")

    # --------------------------------------------------------
    # Read Bronze
    # --------------------------------------------------------

    df = read_bronze(
        spark,
        source_path,
        config["schema"],
    )

    # --------------------------------------------------------
    # Timestamp transformations
    # --------------------------------------------------------

    if config["timestamp_columns"]:

        df = type_cast_timestamps(
            df,
            config["timestamp_columns"],
        )

    # --------------------------------------------------------
    # Dataset-specific transformations
    # --------------------------------------------------------

    if dataset_name == "geolocation":

        df = transform_geolocation(df)

    # --------------------------------------------------------
    # Data quality validation
    # --------------------------------------------------------

    validate_dataframe(
        df,
        config["primary_key"],
    )

    # --------------------------------------------------------
    # Write Silver
    # --------------------------------------------------------

    write_silver(
        df,
        target_path,
    )

    print(
        f"Successfully written: {target_path}"
    )


# ============================================================
# Main
# ============================================================

def main():

    spark = create_spark_session("Shopflow-Silver")

    print("Spark session started")

    try:

        batch_id = get_latest_successful_batch_id()

        if batch_id is None:
            raise ValueError(
                "No successful batch found."
            )

        print(
            f"Processing batch: {batch_id}"
        )

        for dataset_name, config in DATASETS.items():

            process_dataset(
                spark,
                batch_id,
                dataset_name,
                config,
            )

        print(
            "\nSilver transformation "
            "completed successfully."
        )

    finally:

        spark.stop()

        print(
            "Spark session stopped"
        )


if __name__ == "__main__":
    main()