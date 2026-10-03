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


GOLD_TABLE_PATH = gold_dimension_path("dim_product")


# ============================================================
# Build dimension
# ============================================================

def build_dim_product(
    df: DataFrame,
) -> DataFrame:

    df = add_hash_key(
        df,
        "product_key",
        "product_id",
    )

    return (
        df
        .select(
            "product_key",
            "product_id",
            "product_category_name",
            "product_name_lenght",
            "product_description_lenght",
            "product_photos_qty",
            "product_weight_g",
            "product_length_cm",
            "product_height_cm",
            "product_width_cm",
        )
    )


# ============================================================
# Build Gold dimension
# ============================================================

def build_product_dimension(
    spark: SparkSession,
    batch_id: str,
) -> None:

    # --------------------------------------------------------
    # Read Silver
    # --------------------------------------------------------

    silver_df = read_silver(
        spark,
        batch_id,
        "products",
    )

    print(
        f"Silver product rows: "
        f"{silver_df.count()}"
    )

    # --------------------------------------------------------
    # Build dimension
    # --------------------------------------------------------

    dim_product = build_dim_product(
        silver_df
    )

    # --------------------------------------------------------
    # Validate primary key
    # --------------------------------------------------------

    validate_unique_key(
        dim_product,
        ["product_key"],
    )

    # --------------------------------------------------------
    # Write Gold
    # --------------------------------------------------------

    write_gold_table(
        dim_product,
        GOLD_TABLE_PATH,
    )

    print(
        "dim_product processing "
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
        "ShopFlow-Gold-dim-product"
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

        build_product_dimension(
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