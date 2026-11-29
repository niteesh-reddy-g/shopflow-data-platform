
import time
from contextlib import contextmanager

from transformation.common.database import (
    finish_gold_run,
    get_latest_successful_gold_run_id,
    resolve_batch_id,
    start_gold_run,
)
from transformation.common.spark import create_spark_session
from transformation.gold.dimensions.dim_customer import build_dim_customer
from transformation.gold.dimensions.dim_date import build_dim_date
from transformation.gold.dimensions.dim_order import build_order_dimension
from transformation.gold.dimensions.dim_payment_type import (
    build_payment_type_dimension,
)
from transformation.gold.dimensions.dim_product import build_product_dimension
from transformation.gold.dimensions.dim_review import build_review_dimension
from transformation.gold.dimensions.dim_seller import build_seller_dimension
from transformation.gold.facts.fact_payments import build_fact_payments
from transformation.gold.facts.fact_reviews import build_fact_reviews
from transformation.gold.facts.fact_sales import build_fact_sales
from transformation.gold.quality import (
    validate_foreign_key,
    validate_not_null,
    validate_row_count,
    validate_unique_key,
)
from transformation.gold.snapshot import GoldSnapshots

DIMENSION_KEYS = {
    "dim_customer": "customer_key",
    "dim_product": "product_key",
    "dim_seller": "seller_key",
    "dim_order": "order_key",
    "dim_payment_type": "payment_type_key",
    "dim_review": "review_key",
    "dim_date": "date_key",
}

# unique key, columns that must not be null, and
# (fact column, dimension table, dimension key) foreign keys.
FACT_CHECKS = {
    "fact_sales": {
        "unique": ["order_id", "order_item_id"],
        "not_null": [
            "order_key",
            "customer_key",
            "product_key",
            "seller_key",
            "order_date_key",
        ],
        "foreign_keys": [
            ("order_key", "dim_order", "order_key"),
            ("customer_key", "dim_customer", "customer_key"),
            ("product_key", "dim_product", "product_key"),
            ("seller_key", "dim_seller", "seller_key"),
            ("order_date_key", "dim_date", "date_key"),
        ],
    },
    "fact_payments": {
        "unique": ["order_id", "payment_sequential"],
        "not_null": ["order_key", "payment_type_key", "payment_date_key"],
        "foreign_keys": [
            ("order_key", "dim_order", "order_key"),
            ("payment_type_key", "dim_payment_type", "payment_type_key"),
            ("payment_date_key", "dim_date", "date_key"),
        ],
    },
    "fact_reviews": {
        "unique": ["review_id", "order_id"],
        "not_null": ["order_key", "review_key", "review_date_key"],
        "foreign_keys": [
            ("order_key", "dim_order", "order_key"),
            ("review_key", "dim_review", "review_key"),
            ("review_date_key", "dim_date", "date_key"),
        ],
    },
}


@contextmanager
def timed_stage(name):
    start = time.perf_counter()
    print(f"\n[START] {name}", flush=True)

    try:
        yield
    finally:
        elapsed = time.perf_counter() - start
        print(
            f"[END] {name} | Duration: {elapsed:.2f} seconds",
            flush=True,
        )


def main():
    spark = None
    run_id = None
    cached_dataframes = []
    snapshots = GoldSnapshots.default()

    try:
        # ====================================================
        # Spark session creation
        # ====================================================
        with timed_stage("Spark session creation"):
            spark = create_spark_session("ShopFlow-Gold")

        # ====================================================
        # Initialize Gold run
        # ====================================================
        with timed_stage("Initialize Gold run"):
            batch_id = resolve_batch_id()

            if batch_id is None:
                raise ValueError(
                    "No successful Olist ingestion batch found."
                )

            # Resolve before starting this run's metadata record.
            previous_run_id = get_latest_successful_gold_run_id()

            run_id = start_gold_run(batch_id)

            print(
                f"Gold run started: run_id={run_id}, "
                f"batch_id={batch_id}, "
                f"previous_run_id={previous_run_id}",
                flush=True,
            )

        # ====================================================
        # Build dimensions — no Gold writes
        # ====================================================
        with timed_stage("Build all dimensions"):

            with timed_stage("Build dim_customer"):
                previous_dim_customer = (
                    snapshots.read(spark, previous_run_id, "dim_customer")
                    if previous_run_id is not None
                    else None
                )

                dim_customer = build_dim_customer(
                    spark,
                    batch_id,
                    previous=previous_dim_customer,
                )

                if dim_customer is not None:
                    cached_dataframes.append(dim_customer)

            with timed_stage("Build dim_product"):
                dim_product = build_product_dimension(spark, batch_id)

            with timed_stage("Build dim_seller"):
                dim_seller = build_seller_dimension(spark, batch_id)

            with timed_stage("Build dim_order"):
                dim_order = build_order_dimension(spark, batch_id)

            with timed_stage("Build dim_payment_type"):
                dim_payment_type = build_payment_type_dimension(
                    spark, batch_id
                )

            with timed_stage("Build dim_review"):
                dim_review = build_review_dimension(spark, batch_id)

            with timed_stage("Build dim_date"):
                dim_date = build_dim_date(spark)

            dimensions = [
                ("dim_customer", dim_customer),
                ("dim_product", dim_product),
                ("dim_seller", dim_seller),
                ("dim_order", dim_order),
                ("dim_payment_type", dim_payment_type),
                ("dim_review", dim_review),
                ("dim_date", dim_date),
            ]

            for name, df in dimensions:
                if df is None:
                    raise ValueError(
                        f"{name} builder returned None."
                    )

        # ====================================================
        # Build facts using in-memory dimensions
        # ====================================================
        with timed_stage("Build all fact tables"):

            with timed_stage("Build fact_sales"):
                fact_sales = build_fact_sales(
                    spark,
                    batch_id,
                    dim_customer=dim_customer,
                    dim_product=dim_product,
                    dim_seller=dim_seller,
                    dim_order=dim_order,
                )

            with timed_stage("Build fact_payments"):
                fact_payments = build_fact_payments(
                    spark,
                    batch_id,
                    dim_order=dim_order,
                    dim_payment_type=dim_payment_type,
                )

            with timed_stage("Build fact_reviews"):
                fact_reviews = build_fact_reviews(
                    spark,
                    batch_id,
                    dim_order=dim_order,
                    dim_review=dim_review,
                )

            facts = [
                ("fact_sales", fact_sales),
                ("fact_payments", fact_payments),
                ("fact_reviews", fact_reviews),
            ]

            for name, df in facts:
                if df is None:
                    raise ValueError(
                        f"{name} builder returned None."
                    )

        # ====================================================
        # Data-quality checks
        # ====================================================
        frames = dict(dimensions + facts)

        with timed_stage("Data quality checks"):

            with timed_stage("Validate dimensions"):
                for name, key in DIMENSION_KEYS.items():
                    validate_unique_key(frames[name], [key])
                    validate_row_count(frames[name])

            for fact_name, checks in FACT_CHECKS.items():
                with timed_stage(f"Validate {fact_name}"):
                    fact_df = frames[fact_name]

                    validate_unique_key(fact_df, checks["unique"])
                    validate_not_null(fact_df, checks["not_null"])

                    for fact_key, dim_name, dim_key in checks["foreign_keys"]:
                        validate_foreign_key(
                            fact_df,
                            fact_key,
                            frames[dim_name],
                            dim_key,
                        )

                    validate_row_count(fact_df)

            print("All Gold data-quality checks passed.")

        # ====================================================
        # Publish after all validations pass
        # ====================================================

        with timed_stage("Write Gold snapshots"):

            print(
                f"Publishing Gold snapshot for run_id={run_id}...",
                flush=True,
            )

            # Keep one data partition for fact_sales only.
            snapshots.publish(
                run_id,
                {
                    table_name: (
                        df.coalesce(1)
                        if table_name == "fact_sales"
                        else df
                    )
                    for table_name, df in frames.items()
                },
            )

        # ====================================================
        # Count fact records
        # ====================================================
        with timed_stage("Count fact records"):
            sales_count = fact_sales.count()
            payments_count = fact_payments.count()
            reviews_count = fact_reviews.count()

            records_processed = (
                sales_count + payments_count + reviews_count
            )

            print(
                f"Fact counts: sales={sales_count}, "
                f"payments={payments_count}, "
                f"reviews={reviews_count}",
                flush=True,
            )

        # ====================================================
        # Record successful execution
        # ====================================================
        with timed_stage("Update Gold run metadata"):

            finish_gold_run(
                run_id=run_id,
                status="SUCCESS",
                records_processed=records_processed,
            )

        print("Gold run metadata updated: SUCCESS")
        print("Gold pipeline completed successfully.")

    except Exception as exc:
        if run_id is not None:
            try:
                finish_gold_run(
                    run_id=run_id,
                    status="FAILED",
                    error_message=str(exc)[:4000],
                )
                print("Gold run metadata updated: FAILED")
            except Exception as metadata_error:
                print(
                    "Failed to update Gold metadata:",
                    metadata_error,
                )

        raise

    finally:
        for df in cached_dataframes:
            try:
                df.unpersist()
            except Exception as cleanup_error:
                print(
                    "Failed to unpersist cached DataFrame:",
                    cleanup_error,
                )

        if spark is not None:
            spark.stop()

        print("Spark session stopped.")


if __name__ == "__main__":
    main()
