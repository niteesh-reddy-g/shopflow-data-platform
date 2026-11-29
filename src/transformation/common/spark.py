import glob
import os

from pyspark.sql import SparkSession

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY")

# Directory holding the already-downloaded hadoop-aws jars (for example
# ~/.ivy2.5.2/jars). Optional: when unset, Spark resolves the package.
S3A_JARS_DIR = os.getenv("SPARK_S3A_JARS_DIR")


def _s3a_jar_config(builder: SparkSession.Builder) -> SparkSession.Builder:
    if not S3A_JARS_DIR:
        return builder.config(
            "spark.jars.packages",
            "org.apache.hadoop:hadoop-aws:3.5.0",
        )

    jars = sorted(glob.glob(os.path.join(S3A_JARS_DIR, "*.jar")))

    if not jars:
        raise FileNotFoundError(
            f"SPARK_S3A_JARS_DIR has no jars: {S3A_JARS_DIR}"
        )

    # A direct classpath skips Spark's package resolution and jar
    # re-fetch, which delays startup and triggers heartbeater errors.
    classpath = os.pathsep.join(jars)

    return (
        builder
        .config("spark.driver.extraClassPath", classpath)
        .config("spark.executor.extraClassPath", classpath)
    )


def create_spark_session(app_name: str) -> SparkSession:

    spark =  (
        _s3a_jar_config(SparkSession.builder.appName(app_name))
        .config(
            "spark.hadoop.fs.s3a.endpoint",
            MINIO_ENDPOINT,
        )
        .config(
            "spark.hadoop.fs.s3a.access.key",
            MINIO_ACCESS_KEY,
        )
        .config(
            "spark.hadoop.fs.s3a.secret.key",
            MINIO_SECRET_KEY,
        )
        .config(
            "spark.hadoop.fs.s3a.path.style.access",
            "true",
        )
        .config(
            "spark.hadoop.fs.s3a.connection.ssl.enabled",
            "false",
        )
        .config(
            "spark.sql.shuffle.partitions", "8",
        )
        .config(
            "spark.sql.adaptive.enabled", "true"
        )
        .getOrCreate()
    )

    return spark