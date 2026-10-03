from transformation.common.spark import create_spark_session
from transformation.common.database import get_latest_successful_batch_id

from transformation.gold.dimensions.dim_customer import build_dim_customer
from transformation.gold.dimensions.dim_product import build_product_dimension
from transformation.gold.dimensions.dim_seller import build_seller_dimension
from transformation.gold.dimensions.dim_order import build_order_dimension
from transformation.gold.dimensions.dim_payment_type import build_payment_type_dimension
from transformation.gold.dimensions.dim_review import build_review_dimension
from transformation.gold.dimensions.dim_date import build_dim_date

from transformation.gold.facts.fact_sales import build_fact_sales
from transformation.gold.facts.fact_payments import build_fact_payments
from transformation.gold.facts.fact_reviews import build_fact_reviews

from transformation.gold.common import write_gold_table

def main():

    spark = create_spark_session(
        "ShopFlow-Gold"
    )

    try:

        batch_id = get_latest_successful_batch_id()

        if batch_id is None:
            raise ValueError(
                "No successful Olist ingestion batch found."
            )

        print(f"Processing Gold batch: {batch_id}")

        # -----------------------------
        # Dimensions
        # -----------------------------

        print("Building dim_customer...")
        build_dim_customer(spark, batch_id)

        print("Building dim_product...")
        build_product_dimension(spark, batch_id)

        print("Building dim_seller...")
        build_seller_dimension(spark, batch_id)

        print("Building dim_order...")
        build_order_dimension(spark, batch_id)

        print("Building dim_payment_type...")
        build_payment_type_dimension(spark, batch_id)

        print("Building dim_review...")
        build_review_dimension(spark, batch_id)

        print("Building dim_date...")
        build_dim_date(spark)

        # -----------------------------
        # Facts
        # -----------------------------

        print("Building fact_sales...")
        fact_sales = build_fact_sales(
            spark,
            batch_id,
        )
        fact_sales.printSchema()
        fact_sales.select(
            "customer_key"
        ).show(20)

        write_gold_table(
            fact_sales,
            "s3a://shopflow/gold/fact_sales",
        )


        print("Building fact_payments...")

        fact_payments = build_fact_payments(
            spark,
            batch_id,
        )

        write_gold_table(
            fact_payments,
            "s3a://shopflow/gold/fact_payments",
        )


        print("Building fact_reviews...")

        fact_reviews = build_fact_reviews(
            spark,
            batch_id,
        )

        write_gold_table(
            fact_reviews,
            "s3a://shopflow/gold/fact_reviews",
        )
        print("Gold pipeline completed successfully.")

    finally:

        spark.stop()
        print("Spark session stopped.")


if __name__ == "__main__":
    main()