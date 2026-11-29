from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.functions import col


def validate_unique_key(df: DataFrame, columns: list[str],) -> None:
    # Null keys group together, same as distinct(). Stops at the first
    # duplicate group.
    has_duplicate = (
        df.groupBy(*columns)
        .agg(F.count("*").alias("_rows"))
        .where(col("_rows") > 1)
        .limit(1)
        .count()
    )

    if has_duplicate:
        raise ValueError(
            f"Duplicate key detected: {columns}"
        )

def validate_not_null(
        df: DataFrame, 
        columns: list[str],
) -> None:
    for column in columns:
        count = (
            df.filter(col(column).isNull())
            .count()
        )
        if count>0:
            raise ValueError(
                f"{column} contains {count} NULL values."
            )

def validate_foreign_key(
        fact_df: DataFrame,
        fact_key: str,
        dim_df: DataFrame,
        dim_key: str
) -> None:
    fact_keys = (
        fact_df
        .select(col(fact_key).alias("_fact_key"))
        .where(col("_fact_key").isNotNull())
    )

    dim_keys = dim_df.select(
        col(dim_key).alias("_dim_key")
    )

    invalid = (
        fact_keys
        .join(
            dim_keys,
            col("_fact_key") == col("_dim_key"),
            "left_anti",
        )
        .count()
    )
    if invalid > 0:
        raise ValueError(
            f"{fact_key} contains {invalid} invalid foreign keys."
        )

def validate_row_count(
        df: DataFrame,
        minimum_rows: int=1,
) -> None:
    count = df.count()
    if count < minimum_rows:
        raise ValueError(
            f"Row count {count} is below minimum {minimum_rows}"
        )