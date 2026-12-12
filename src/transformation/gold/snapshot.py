from pyspark.sql import DataFrame, SparkSession

from transformation.common.paths import BUCKET

GOLD_TABLES = (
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
)


class GoldSnapshots:
    """
    Gold snapshots under one root URI, one immutable folder per run:
    <root>/runs/run_id=<n>/<table>.

    Storage only. Callers resolve run ids (Postgres) and pass them in.
    """

    def __init__(self, root: str):
        self.root = root.rstrip("/")

    @classmethod
    def default(cls) -> "GoldSnapshots":
        return cls(f"s3a://{BUCKET}/gold")

    def path(self, run_id: int, table: str) -> str:
        if table not in GOLD_TABLES:
            raise ValueError(f"Unknown Gold table: {table}")

        return f"{self.root}/runs/run_id={int(run_id)}/{table}"

    def publish(self, run_id: int, tables: dict[str, DataFrame]) -> None:
        """
        Write every Gold table for the run. Fails if the run's folder
        already exists: published snapshots are never replaced.
        """

        expected = set(GOLD_TABLES)
        given = set(tables)

        if given != expected:
            raise ValueError(
                "Gold snapshot needs exactly the Gold tables. "
                f"Missing: {sorted(expected - given)}; "
                f"unexpected: {sorted(given - expected)}"
            )

        for table in GOLD_TABLES:
            path = self.path(run_id, table)

            tables[table].write.mode("errorifexists").parquet(path)

            print(f"Gold table written to: {path}")

    def read(
        self,
        spark: SparkSession,
        run_id: int,
        table: str,
    ) -> DataFrame:
        return spark.read.parquet(self.path(run_id, table))
