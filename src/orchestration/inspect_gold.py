from transformation.common.spark import create_spark_session

RUN_ID = 11
GOLD_PATH = f"s3a://shopflow/gold/runs/run_id={RUN_ID}"


def main():
    spark = create_spark_session("InspectGoldSchemas")

    try:
        tables = [
            "dim_customer",
            "dim_date",
            "dim_order",
            "dim_payment_type",
            "dim_product",
            "dim_review",
            "dim_seller",
            "fact_payments",
            "fact_reviews",
            "fact_sales",
        ]

        for table in tables:
            print(f"\n{'=' * 60}")
            print(f"TABLE: {table}")
            print("=" * 60)

            df = spark.read.parquet(f"{GOLD_PATH}/{table}")
            df.printSchema()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()