import hashlib
import os
from datetime import datetime, timezone
from pathlib import Path

import boto3
import pandas as pd
import psycopg


DATASETS = {
    "orders": "olist_orders_dataset.csv",
    "customers": "olist_customers_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "order_payments": "olist_order_payments_dataset.csv",
    "order_reviews": "olist_order_reviews_dataset.csv",
    "products": "olist_products_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "geolocation": "olist_geolocation_dataset.csv",
    "category_translation": "product_category_name_translation.csv",
}

DATA_DIR = Path("data/olist")

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY")
BUCKET = os.getenv("BUCKET")

PG_HOST = os.getenv("PG_HOST")
PG_PORT = os.getenv("PG_PORT")
PG_DB = os.getenv("PG_DB")
PG_USER = os.getenv("PG_USER")
PG_PASSWORD = os.getenv("PG_PASSWORD")


def sha256_file(path: Path) -> str:
    sha256 = hashlib.sha256()

    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            sha256.update(chunk)

    return sha256.hexdigest()


def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        region_name="us-east-1",
    )


def main():
    batch_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    s3 = get_s3_client()

    with psycopg.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DB,
        user=PG_USER,
        password=PG_PASSWORD,
    ) as conn:

        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO batch_runs (
                    batch_id,
                    pipeline_name,
                    source_name,
                    started_at,
                    status
                )
                VALUES (%s, %s, %s, %s, %s)
                """,
                (
                    batch_id,
                    "olist_batch_ingestion",
                    "olist_public_dataset",
                    datetime.now(timezone.utc),
                    "RUNNING",
                ),
            )

        total_rows = 0

        try:
            for dataset_name, filename in DATASETS.items():

                source_path = DATA_DIR / filename

                if not source_path.exists():
                    raise FileNotFoundError(
                        f"Missing source file: {source_path}"
                    )

                df = pd.read_csv(source_path)
                row_count = len(df)
                checksum = sha256_file(source_path)

                object_key = (
                    f"bronze/olist/"
                    f"batch_id={batch_id}/"
                    f"{dataset_name}/"
                    f"{filename}"
                )

                s3.upload_file(
                    str(source_path),
                    BUCKET,
                    object_key,
                )

                storage_path = f"s3://{BUCKET}/{object_key}"

                cur = conn.cursor()

                cur.execute(
                    """
                    INSERT INTO ingestion_manifests (
                        batch_id,
                        dataset_name,
                        source_file,
                        row_count,
                        storage_path,
                        checksum
                    )
                    VALUES (%s, %s, %s, %s, %s, %s)
                    """,
                    (
                        batch_id,
                        dataset_name,
                        filename,
                        row_count,
                        storage_path,
                        checksum,
                    ),
                )

                total_rows += row_count

                print(
                    f"{dataset_name}: "
                    f"{row_count:,} rows → {storage_path}"
                )

            cur.execute(
                """
                UPDATE batch_runs
                SET
                    completed_at = %s,
                    status = 'SUCCESS',
                    records_processed = %s
                WHERE batch_id = %s
                """,
                (
                    datetime.now(timezone.utc),
                    total_rows,
                    batch_id,
                ),
            )

            conn.commit()

            print(f"\nBatch {batch_id} completed successfully.")
            print(f"Total rows: {total_rows:,}")

        except Exception:
            conn.rollback()

            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE batch_runs
                    SET
                        completed_at = %s,
                        status = 'FAILED'
                    WHERE batch_id = %s
                    """,
                    (
                        datetime.now(timezone.utc),
                        batch_id,
                    ),
                )

            conn.commit()
            raise


if __name__ == "__main__":
    main()