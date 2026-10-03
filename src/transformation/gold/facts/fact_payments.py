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


GOLD_TABLE_PATH = gold_dimension_path("fact_payments")
ORDER_DIM_PATH = gold_dimension_path("dim_order")
PAYMENT_TYPE_DIM_PATH = gold_dimension_path("dim_payment_type")


def build_fact_payments(
    spark: SparkSession,
    batch_id: str,
) -> DataFrame:
    """Build one payment record per order and payment sequence.

    Olist does not supply a payment timestamp. The order purchase timestamp is
    therefore used as the business date for payment_date_key.
    """

    order_payments = read_silver(
        spark,
        batch_id,
        "order_payments",
    )

    print(
        f"Silver payment rows: {order_payments.count()}"
    )

    dim_order = read_dimension(
        spark,
        ORDER_DIM_PATH,
    )

    dim_payment_type = read_dimension(
        spark,
        PAYMENT_TYPE_DIM_PATH,
    )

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

    payments = (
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

    return payments


def main():

    spark = create_spark_session(
        "ShopFlow-Gold-fact-payments"
    )

    try:

        batch_id = get_latest_successful_batch_id()

        if batch_id is None:
            raise ValueError(
                "No successful Olist ingestion batch found."
            )

        print(f"Processing batch: {batch_id}")

        fact_payments = build_fact_payments(
            spark,
            batch_id,
        )

        print(
            f"Fact payment rows: {fact_payments.count()}"
        )

        validate_unique_key(
            fact_payments,
            [
                "order_id",
                "payment_sequential",
            ],
        )

        required_keys = [
            "order_key",
            "payment_type_key",
            "payment_date_key",
        ]

        for key in required_keys:

            null_count = (
                fact_payments
                .filter(col(key).isNull())
                .count()
            )

            if null_count > 0:
                raise ValueError(
                    f"{key} contains {null_count} NULL values."
                )

        write_gold_table(
            fact_payments,
            GOLD_TABLE_PATH,
        )

        print(
            "fact_payments processing completed successfully."
        )

    finally:

        spark.stop()

        print("Spark session stopped.")


if __name__ == "__main__":
    main()
