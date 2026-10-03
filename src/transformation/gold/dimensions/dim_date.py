from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col,
    dayofmonth,
    dayofweek,
    dayofyear,
    date_format,
    lit,
    month,
    quarter,
    sequence,
    to_date,
    year,
)


from transformation.common.paths import gold_dimension_path
from transformation.common.spark import create_spark_session
from transformation.gold.common import (
    add_hash_key,
    validate_unique_key,
    write_gold_table,
)


GOLD_TABLE_PATH = gold_dimension_path("dim_date")


def build_dim_date(
    spark: SparkSession,
    start_date: str = "2016-01-01",
    end_date: str = "2020-12-31",
) -> DataFrame:

    df = (
        spark.range(1)
        .select(
            sequence(
                to_date(lit(start_date)),
                to_date(lit(end_date)),
            ).alias("date")
        )
        .selectExpr("explode(date) AS date")
    )

    df = (
        df
        .withColumn(
            "date_key",
            date_format(col("date"), "yyyyMMdd").cast("int"),
        )
        .withColumn("year", year("date"))
        .withColumn("quarter", quarter("date"))
        .withColumn("month", month("date"))
        .withColumn(
            "month_name",
            date_format("date", "MMMM"),
        )
        .withColumn(
            "day",
            dayofmonth("date"),
        )
        .withColumn(
            "day_of_year",
            dayofyear("date"),
        )
        .withColumn(
            "day_of_week",
            dayofweek("date"),
        )
        .withColumn(
            "day_name",
            date_format("date", "EEEE"),
        )
        .withColumn(
            "week_of_year",
            date_format("date", "w").cast("int"),
        )
    )

    return df.select(
        "date_key",
        "date",
        "year",
        "quarter",
        "month",
        "month_name",
        "day",
        "day_of_year",
        "day_of_week",
        "day_name",
        "week_of_year",
    )


def main():

    spark = create_spark_session(
        "ShopFlow-Gold-dim-date"
    )

    try:

        dim_date = build_dim_date(spark)

        validate_unique_key(
            dim_date,
            ["date_key"],
        )

        write_gold_table(
            dim_date,
            GOLD_TABLE_PATH,
        )

        print(
            "dim_date processing completed successfully."
        )

    finally:

        spark.stop()
        print("Spark session stopped.")


if __name__ == "__main__":
    main()