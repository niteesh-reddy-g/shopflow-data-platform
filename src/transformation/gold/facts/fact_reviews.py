from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, date_format

from transformation.common.database import get_latest_successful_batch_id
from transformation.common.paths import gold_dimension_path
from transformation.common.spark import create_spark_session

from transformation.gold.common import (
    read_dimension,
    read_silver,
    validate_unique_key,
    write_gold_table,
)


GOLD_TABLE_PATH = gold_dimension_path("fact_reviews")
ORDER_DIM_PATH = gold_dimension_path("dim_order")
REVIEW_DIM_PATH = gold_dimension_path("dim_review")


def build_fact_reviews(
    spark: SparkSession,
    batch_id: str,
) -> DataFrame:
    """Build one review record per review and order."""

    order_reviews = read_silver(
        spark,
        batch_id,
        "order_reviews",
    )

    print(
        f"Silver review rows: {order_reviews.count()}"
    )

    dim_order = read_dimension(
        spark,
        ORDER_DIM_PATH,
    )

    dim_review = read_dimension(
        spark,
        REVIEW_DIM_PATH,
    )

    reviews = (
        order_reviews.alias("or")
        .join(
            dim_order.alias("o"),
            col("or.order_id") == col("o.order_id"),
            "inner",
        )
        .select(
            col("or.review_id"),
            col("or.order_id"),
            col("or.review_score"),
            col("or.review_creation_date"),
            col("o.order_key"),
        )
    )

    reviews = (
        reviews.alias("r")
        .join(
            dim_review.alias("dr"),
            (
                (col("r.review_id") == col("dr.review_id"))
                & (col("r.order_id") == col("dr.order_id"))
            ),
            "left",
        )
        .select(
            col("r.*"),
            col("dr.review_key"),
        )
    )

    return (
        reviews
        .withColumn(
            "review_date_key",
            date_format(
                col("review_creation_date"),
                "yyyyMMdd",
            ).cast("int"),
        )
        .select(
            "order_key",
            "review_key",
            "review_date_key",
            "review_id",
            "order_id",
            "review_score",
        )
    )


def main():

    spark = create_spark_session(
        "ShopFlow-Gold-fact-reviews"
    )

    try:

        batch_id = get_latest_successful_batch_id()

        if batch_id is None:
            raise ValueError(
                "No successful Olist ingestion batch found."
            )

        print(f"Processing batch: {batch_id}")

        fact_reviews = build_fact_reviews(
            spark,
            batch_id,
        )

        print(
            f"Fact review rows: {fact_reviews.count()}"
        )

        validate_unique_key(
            fact_reviews,
            [
                "review_id",
                "order_id",
            ],
        )

        required_keys = [
            "order_key",
            "review_key",
            "review_date_key",
        ]

        for key in required_keys:

            null_count = (
                fact_reviews
                .filter(col(key).isNull())
                .count()
            )

            if null_count > 0:
                raise ValueError(
                    f"{key} contains {null_count} NULL values."
                )

        write_gold_table(
            fact_reviews,
            GOLD_TABLE_PATH,
        )

        print(
            "fact_reviews processing completed successfully."
        )

    finally:

        spark.stop()

        print("Spark session stopped.")


if __name__ == "__main__":
    main()
