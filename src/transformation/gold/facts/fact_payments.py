
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, date_format

from transformation.common.database import get_latest_successful_batch_id
from transformation.common.spark import create_spark_session

from transformation.gold.common import read_silver
from transformation.gold.quality import validate_unique_key


def build_fact_payments(
    spark: SparkSession,
    batch_id: str,
    dim_order: DataFrame,
    dim_payment_type: DataFrame,
) -> DataFrame:
    """Build one payment record per order and payment sequence.

    Olist does not supply a payment timestamp. The order purchase
    timestamp is used as the business date for payment_date_key.
    """

    # --------------------------------------------------------
    # Read Silver payments
    # --------------------------------------------------------

    order_payments = read_silver(
        spark,
        batch_id,
        "order_payments",
    )

    print(f"Silver payment rows: {order_payments.count()}")

    # --------------------------------------------------------
    # Join order dimension
    # --------------------------------------------------------

    payments = (
        order_payments.alias("op")
        .join(
            dim_order.alias("o"),
            col("op.order_id") == col("o.order_id"),
            "inner",
        )
        .select(
            col("op.order_id"),
            col("op.payment_sequential"),
            col("op.payment_type"),
            col("op.payment_installments"),
            col("op.payment_value"),
            col("o.order_key"),
            col("o.order_purchase_timestamp"),
        )
    )

    # --------------------------------------------------------
    # Join payment type dimension
    # --------------------------------------------------------

    payments = (
        payments.alias("p")
        .join(
            dim_payment_type.alias("pt"),
            col("p.payment_type") == col("pt.payment_type"),
            "left",
        )
        .select(
            col("p.*"),
            col("pt.payment_type_key"),
        )
    )

    # --------------------------------------------------------
    # Derive payment date key
    # --------------------------------------------------------

    fact_payments = (
        payments
        .withColumn(
            "payment_date_key",
            date_format(
                col("order_purchase_timestamp"),
                "yyyyMMdd",
            ).cast("int"),
        )
        .select(
            "order_key",
            "payment_type_key",
            "payment_date_key",
            "order_id",
            "payment_sequential",
            "payment_installments",
            "payment_value",
        )
    )

    return fact_payments


def main():
    """Standalone testing only; does not publish Gold tables."""

    spark = create_spark_session("ShopFlow-Gold-fact-payments-test")

    try:
        batch_id = get_latest_successful_batch_id()

        if batch_id is None:
            raise ValueError(
                "No successful Olist ingestion batch found."
            )

        from transformation.gold.dimensions.dim_order import (
            build_order_dimension,
        )
        from transformation.gold.dimensions.dim_payment_type import (
            build_payment_type_dimension,
        )

        dim_order = build_order_dimension(spark, batch_id)
        dim_payment_type = build_payment_type_dimension(
            spark,
            batch_id,
        )

        fact_payments = build_fact_payments(
            spark,
            batch_id,
            dim_order=dim_order,
            dim_payment_type=dim_payment_type,
        )

        print(f"Fact payment rows: {fact_payments.count()}")

        validate_unique_key(
            fact_payments,
            ["order_id", "payment_sequential"],
        )

        print("fact_payments grain validation passed.")

        dim_order.unpersist()
        dim_payment_type.unpersist()

    finally:
        spark.stop()
        print("Spark session stopped.")


if __name__ == "__main__":
    main()
