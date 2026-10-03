from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col,
    coalesce,
    date_format,
    lit,
)

from transformation.common.database import get_latest_successful_batch_id
from transformation.common.spark import create_spark_session

from transformation.gold.common import (
    read_dimension,
    read_silver,
    validate_unique_key,
    write_gold_table,
)


GOLD_TABLE_PATH = "s3a://shopflow/gold/fact_sales"


CUSTOMER_DIM_PATH = "s3a://shopflow/gold/dim_customer"
PRODUCT_DIM_PATH = "s3a://shopflow/gold/dim_product"
SELLER_DIM_PATH = "s3a://shopflow/gold/dim_seller"
ORDER_DIM_PATH = "s3a://shopflow/gold/dim_order"


def build_fact_sales(
    spark: SparkSession,
    batch_id: str,
) -> DataFrame:

    # ---------------------------------------------------------
    # Read Silver
    # ---------------------------------------------------------

    order_items = read_silver(
        spark,
        batch_id,
        "order_items",
    )

    print(
        f"Silver order item rows: {order_items.count()}"
    )

    # ---------------------------------------------------------
    # Read dimensions
    # ---------------------------------------------------------

    dim_order = read_dimension(
        spark,
        ORDER_DIM_PATH,
    )

    dim_customer = read_dimension(
        spark,
        CUSTOMER_DIM_PATH,
    )

    dim_product = read_dimension(
        spark,
        PRODUCT_DIM_PATH,
    )

    dim_seller = read_dimension(
        spark,
        SELLER_DIM_PATH,
    )

    # ---------------------------------------------------------
    # Join Order
    # ---------------------------------------------------------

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

    # ---------------------------------------------------------
    # Resolve SCD2 Customer
    #
    # Customer version must be valid when the order was purchased.
    # ---------------------------------------------------------

    print("=== CUSTOMER DIMENSION SAMPLE ===")
    dim_customer.select(
        "customer_id",
        "valid_from",
        "valid_to",
        "is_current",
    ).show(20, truncate=False)

    print("=== SALES SAMPLE ===")
    sales.select(
        "customer_id",
        "order_purchase_timestamp",
    ).show(20, truncate=False)

    test = (
        sales.alias("s")
        .join(
            dim_customer.alias("c"),
            col("s.customer_id") == col("c.customer_id"),
            "left",
        )
        .select(
            col("s.customer_id"),
            col("s.order_purchase_timestamp"),
            col("c.customer_key"),
            col("c.valid_from"),
            col("c.valid_to"),
            col("c.is_current"),
        )
    )
    
    print("=== CUSTOMER NATURAL KEY JOIN ===")
    test.show(20, truncate=False)

    sales = (
        sales.alias("s")
        .join(
            dim_customer.alias("c"),
            (
                (col("s.customer_id") == col("c.customer_id"))
                &
                (
                    col("s.order_purchase_timestamp")
                    >= col("c.valid_from")
                )
                &
                (
                    col("c.valid_to").isNull()
                    |
                    (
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

    # ---------------------------------------------------------
    # Join Product
    # ---------------------------------------------------------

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

    # ---------------------------------------------------------
    # Join Seller
    # ---------------------------------------------------------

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

    # ---------------------------------------------------------
    # Create date key + measures
    # ---------------------------------------------------------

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
            (
                coalesce(col("price"), lit(0))
                +
                coalesce(col("freight_value"), lit(0))
            ),
        )
        .select(
            # Dimension foreign keys
            "order_key",
            "customer_key",
            "product_key",
            "seller_key",
            "order_date_key",

            # Degenerate/business identifiers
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


def main():

    spark = create_spark_session(
        "ShopFlow-Gold-fact-sales"
    )

    try:

        batch_id = get_latest_successful_batch_id()

        if batch_id is None:
            raise ValueError(
                "No successful Olist ingestion batch found."
            )

        print(
            f"Processing batch: {batch_id}"
        )

        fact_sales = build_fact_sales(
            spark,
            batch_id,
        )

        print(
            f"Fact sales rows: {fact_sales.count()}"
        )

        # -----------------------------------------------------
        # Validate fact grain
        # -----------------------------------------------------

        validate_unique_key(
            fact_sales,
            [
                "order_id",
                "order_item_id",
            ],
        )

        # -----------------------------------------------------
        # Validate foreign keys
        # -----------------------------------------------------

        required_keys = [
            "order_key",
            "customer_key",
            "product_key",
            "seller_key",
            "order_date_key",
        ]

        for key in required_keys:

            null_count = (
                fact_sales
                .filter(col(key).isNull())
                .count()
            )

            if null_count > 0:
                raise ValueError(
                    f"{key} contains {null_count} NULL values."
                )

        # -----------------------------------------------------
        # Write Gold
        # -----------------------------------------------------

        write_gold_table(
            fact_sales,
            GOLD_TABLE_PATH,
        )

        print(
            "fact_sales processing completed successfully."
        )

    finally:

        spark.stop()

        print(
            "Spark session stopped."
        )


if __name__ == "__main__":
    main()