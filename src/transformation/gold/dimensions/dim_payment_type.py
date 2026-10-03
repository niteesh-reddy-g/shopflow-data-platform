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


GOLD_TABLE_PATH = gold_dimension_path("dim_payment_type")


def build_dim_payment_type(
    df: DataFrame,
) -> DataFrame:

    df = (
        df.select("payment_type")
        .where("payment_type IS NOT NULL")
        .dropDuplicates()
    )

    df = add_hash_key(
        df,
        "payment_type_key",
        "payment_type",
    )

    return (
        df.select(
            "payment_type_key",
            "payment_type",
        )
    )


def build_payment_type_dimension(
    spark: SparkSession,
    batch_id: str,
) -> DataFrame:

    silver_df = read_silver(
        spark,
        batch_id,
        "order_payments",
    )

    print(
        f"Silver payment rows: {silver_df.count()}"
    )

    dim_payment_type = build_dim_payment_type(
        silver_df
    )

    validate_unique_key(
        dim_payment_type,
        ["payment_type_key"],
    )

    write_gold_table(
        dim_payment_type,
        GOLD_TABLE_PATH,
    )

    print(
        "dim_payment_type processing completed successfully."
    )

    return dim_payment_type


def main():

    spark = create_spark_session(
        "ShopFlow-Gold-dim-payment-type"
    )

    try:

        batch_id = get_latest_successful_batch_id()

        if batch_id is None:
            raise ValueError(
                "No successful Olist ingestion batch found."
            )

        print(f"Processing batch: {batch_id}")

        build_payment_type_dimension(
            spark,
            batch_id,
        )

    finally:

        spark.stop()
        print("Spark session stopped.")


if __name__ == "__main__":
    main()