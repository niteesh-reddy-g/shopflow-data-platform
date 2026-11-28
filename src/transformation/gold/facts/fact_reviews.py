
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, date_format

from transformation.common.database import get_latest_successful_batch_id
from transformation.common.spark import create_spark_session

from transformation.gold.common import read_silver
from transformation.gold.quality import validate_unique_key


def build_fact_reviews(
    spark: SparkSession,
    batch_id: str,
    dim_order: DataFrame,
    dim_review: DataFrame,
) -> DataFrame:
    """Build one review record per review and order."""

    # --------------------------------------------------------
    # Read Silver reviews
    # --------------------------------------------------------

    order_reviews = read_silver(
        spark,
        batch_id,
        "order_reviews",
    )

    print(f"Silver review rows: {order_reviews.count()}")

    # --------------------------------------------------------
    # Join order dimension
    # --------------------------------------------------------

    reviews = (
        order_reviews.alias("rev")
        .join(
            dim_order.alias("o"),
            col("rev.order_id") == col("o.order_id"),
            "inner",
        )
        .select(
            col("rev.review_id"),
            col("rev.order_id"),
            col("rev.review_score"),
            col("rev.review_creation_date"),
            col("o.order_key"),
        )
    )

    # --------------------------------------------------------
    # Join review dimension
    # --------------------------------------------------------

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

    # --------------------------------------------------------
    # Derive review date key and select fact columns
    # --------------------------------------------------------

    fact_reviews = (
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

    return fact_reviews


def main():
    """Standalone testing only; does not publish Gold tables."""

    spark = create_spark_session("ShopFlow-Gold-fact-reviews-test")

    try:
        batch_id = get_latest_successful_batch_id()

        if batch_id is None:
            raise ValueError(
                "No successful Olist ingestion batch found."
            )

        from transformation.gold.dimensions.dim_order import (
            build_order_dimension,
        )
        from transformation.gold.dimensions.dim_review import (
            build_review_dimension,
        )

        dim_order = build_order_dimension(spark, batch_id)
        dim_review = build_review_dimension(spark, batch_id)

        fact_reviews = build_fact_reviews(
            spark,
            batch_id,
            dim_order=dim_order,
            dim_review=dim_review,
        )

        print(f"Fact review rows: {fact_reviews.count()}")

        validate_unique_key(
            fact_reviews,
            ["review_id", "order_id"],
        )

        print("fact_reviews grain validation passed.")

        dim_order.unpersist()
        dim_review.unpersist()

    finally:
        spark.stop()
        print("Spark session stopped.")


if __name__ == "__main__":
    main()
