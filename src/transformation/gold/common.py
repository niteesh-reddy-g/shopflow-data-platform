from datetime import UTC, datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    coalesce,
    col,
    concat_ws,
    lit,
    sha2,
    trim,
)

from transformation.common.paths import silver_path

# ============================================================
# Batch utilities
# ============================================================

def batch_id_to_timestamp(batch_id: str) -> datetime:
    """
    Convert batch_id into a timezone-aware UTC timestamp.

    Example:
        20260919T114450Z
        -> 2026-09-19 11:44:50+00:00
    """

    return datetime.strptime(
        batch_id,
        "%Y%m%dT%H%M%SZ",
    ).replace(tzinfo=UTC)


# ============================================================
# Read Silver
# ============================================================

def read_silver(
    spark: SparkSession,
    batch_id: str,
    dataset: str
) -> DataFrame:

    path = silver_path(
        batch_id,
        dataset,
    )

    print(
        f"Reading Silver {dataset}: {path}"
    )

    return spark.read.parquet(path)


# ============================================================
# Hash / Key utilities
# ============================================================

def hash_columns(*columns):
    """
    Generate a deterministic SHA-256 hash from one or more Spark columns or column names.
    """

    expressions = []

    for column in columns:

        if isinstance(column, str):
            expression = col(column)
        else:
            expression = column

        expressions.append(
            coalesce(
                trim(expression.cast("string")),
                lit("<NULL>"),
            )
        )

    return sha2(
        concat_ws("||", *expressions),
        256,
    )


def add_hash_key(
    df: DataFrame,
    key_column: str,
    *source_columns,
) -> DataFrame:
    """
    Add a deterministic hash-based key to a DataFrame.
    """

    return df.withColumn(
        key_column,
        hash_columns(*source_columns),
    )


