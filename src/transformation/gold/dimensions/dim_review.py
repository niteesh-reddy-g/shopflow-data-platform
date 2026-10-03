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


GOLD_TABLE_PATH = gold_dimension_path("dim_review")


def build_dim_review(
    df: DataFrame,
) -> DataFrame:

    df = add_hash_key(
        df,
        "review_key",
        "review_id",
        "order_id",
    )

    return (
        df.select(
            "review_key",
            "review_id",
            "order_id",
            "review_comment_title",
            "review_comment_message",
            "review_creation_date",
            "review_answer_timestamp",
        )
    )


def build_review_dimension(
    spark: SparkSession,
    batch_id: str,
) -> DataFrame:

    silver_df = read_silver(
        spark,
        batch_id,
        "order_reviews",
    )

    print(
        f"Silver review rows: {silver_df.count()}"
    )

    dim_review = build_dim_review(
        silver_df
    )

    validate_unique_key(
        dim_review,
        ["review_key"],
    )

    write_gold_table(
        dim_review,
        GOLD_TABLE_PATH,
    )

    print(
        "dim_review processing completed successfully."
    )

    return dim_review


def main():

    spark = create_spark_session(
        "ShopFlow-Gold-dim-review"
    )

    try:

        batch_id = get_latest_successful_batch_id()

        if batch_id is None:
            raise ValueError(
                "No successful Olist ingestion batch found."
            )

        print(f"Processing batch: {batch_id}")

        build_review_dimension(
            spark,
            batch_id,
        )

    finally:

        spark.stop()
        print("Spark session stopped.")


if __name__ == "__main__":
    main()