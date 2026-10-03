from pyspark.sql import DataFrame
from pyspark.sql.functions import col

def validate_unique_key(df: DataFrame, columns: list[str],) -> None:
    total = df.count()

    distinct = df.select(*columns).distinct().count()

    if total != distinct:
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
    invalid = (
        fact_df
        .select(fact_key)
        .where(col(fact_key).isNotNull())
        .join(
            dim_df.select(dim_key),
            col(fact_key) == col(dim_key),
            "left_anti",
        )
        .count()
    )

    if invalid > 0:
        raise ValueError(
            f"{fact_key} contains {invalid} invalid foreign keys."
        )

def validate_row_counts(
        df: DataFrame,
        minimum_rows: int=1,
) -> None:
    count = df.count()
    if count < minimum_rows:
        raise ValueError(
            f"Row count {count} is below minimum m{minimum_rows}"
        )