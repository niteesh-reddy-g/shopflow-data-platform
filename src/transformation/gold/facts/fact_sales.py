
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col,
    coalesce,
    date_format,
    lit,
)

from transformation.common.database import get_latest_successful_batch_id
from transformation.common.spark import create_spark_session

from transformation.gold.common import read_silver
from transformation.gold.quality import validate_unique_key


# ============================================================
# Build fact_sales
# ============================================================

def build_fact_sales(
    spark: SparkSession,
    batch_id: str,
    dim_customer: DataFrame,
    dim_product: DataFrame,
    dim_seller: DataFrame,
    dim_order: DataFrame,
) -> DataFrame:

    # --------------------------------------------------------
    # Read Silver order items
    # --------------------------------------------------------

    order_items = read_silver(
        spark,
        batch_id,
        "order_items",
    )

    print(f"Silver order item rows: {order_items.count()}")

    # --------------------------------------------------------
    # Join order dimension
    # --------------------------------------------------------

    sales = (
        order_items.alias("oi")
        .join(
            dim_order.alias("o"),
            col("oi.order_id") == col("o.order_id"),
            "inner",
        )
        .select(
            col("oi.order_id"),
            col("oi.order_item_id"),
            col("oi.product_id"),
            col("oi.seller_id"),
            col("oi.shipping_limit_date"),
            col("oi.price"),
            col("oi.freight_value"),
            col("o.order_key"),
            col("o.customer_id"),
            col("o.order_purchase_timestamp"),
        )
    )

    # --------------------------------------------------------
    # Resolve SCD2 customer version
    #
    # Match the customer version valid at order purchase time.
    # valid_from is inclusive; valid_to is exclusive.
    # --------------------------------------------------------

    sales = (
        sales.alias("s")
        .join(
            dim_customer.alias("c"),
            (
                (col("s.customer_id") == col("c.customer_id"))
                & (
                    col("s.order_purchase_timestamp")
                    >= col("c.valid_from")
                )
                & (
                    col("c.valid_to").isNull()
                    | (
                        col("s.order_purchase_timestamp")
                        < col("c.valid_to")
                    )
                )
            ),
            "left",
        )
        .select(
            col("s.*"),
            col("c.customer_key"),
        )
    )

    # --------------------------------------------------------
    # Join product dimension
    # --------------------------------------------------------

    sales = (
        sales.alias("s")
        .join(
            dim_product.alias("p"),
            col("s.product_id") == col("p.product_id"),
            "left",
        )
        .select(
            col("s.*"),
            col("p.product_key"),
        )
    )

    # --------------------------------------------------------
    # Join seller dimension
    # --------------------------------------------------------

    sales = (
        sales.alias("s")
        .join(
            dim_seller.alias("se"),
            col("s.seller_id") == col("se.seller_id"),
            "left",
        )
        .select(
            col("s.*"),
            col("se.seller_key"),
        )
    )

    # --------------------------------------------------------
    # Derive date key and sales measure
    # --------------------------------------------------------

    fact_sales = (
        sales
        .withColumn(
            "order_date_key",
            date_format(
                col("order_purchase_timestamp"),
                "yyyyMMdd",
            ).cast("int"),
        )
        .withColumn(
            "line_total_amount",
            coalesce(col("price"), lit(0))
            + coalesce(col("freight_value"), lit(0)),
        )
        .select(
            # Dimension foreign keys
            "order_key",
            "customer_key",
            "product_key",
            "seller_key",
            "order_date_key",

            # Business identifiers
            "order_id",
            "order_item_id",

            # Dates
            "order_purchase_timestamp",
            "shipping_limit_date",

            # Measures
            "price",
            "freight_value",
            "line_total_amount",
        )
    )

    return fact_sales


# ============================================================
# Standalone testing
# ============================================================

def main():

    spark = create_spark_session("ShopFlow-Gold-fact-sales-test")

    try:
        batch_id = get_latest_successful_batch_id()

        if batch_id is None:
            raise ValueError(
                "No successful Olist ingestion batch found."
            )

        # Build dimensions without publishing them to Gold.
        # This test assumes these builders have also been
        # refactored to return DataFrames without writing.
        from transformation.gold.dimensions.dim_customer import (
            build_dim_customer,
        )
        from transformation.gold.dimensions.dim_product import (
            build_product_dimension,
        )
        from transformation.gold.dimensions.dim_seller import (
            build_seller_dimension,
        )
        from transformation.gold.dimensions.dim_order import (
            build_order_dimension,
        )

        dim_customer = build_dim_customer(spark, batch_id)
        dim_product = build_product_dimension(spark, batch_id)
        dim_seller = build_seller_dimension(spark, batch_id)
        dim_order = build_order_dimension(spark, batch_id)

        fact_sales = build_fact_sales(
            spark,
            batch_id,
            dim_customer=dim_customer,
            dim_product=dim_product,
            dim_seller=dim_seller,
            dim_order=dim_order,
        )

        print(f"Fact sales rows: {fact_sales.count()}")

        validate_unique_key(
            fact_sales,
            ["order_id", "order_item_id"],
        )

        print("fact_sales grain validation passed.")

        for df in (
            dim_customer,
            dim_product,
            dim_seller,
            dim_order,
        ):
            df.unpersist()

    finally:
        spark.stop()
        print("Spark session stopped.")


if __name__ == "__main__":
    main()
