import hashlib
import os
from datetime import UTC, datetime
from pathlib import Path

import boto3
import pandas as pd

from transformation.common.database import batch_run
from transformation.common.paths import BUCKET, bronze_object_key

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

DATA_DIR = Path(os.getenv("OLIST_DATA_DIR", "data/olist"))

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY")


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
    batch_id = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")

    s3 = get_s3_client()

    with batch_run(
        batch_id,
        "olist_batch_ingestion",
        "olist_public_dataset",
    ) as run:

        for dataset_name, filename in DATASETS.items():

            source_path = DATA_DIR / filename

            if not source_path.exists():
                raise FileNotFoundError(
                    f"Missing source file: {source_path}"
                )

            df = pd.read_csv(source_path)
            row_count = len(df)
            checksum = sha256_file(source_path)

            object_key = bronze_object_key(batch_id, dataset_name, filename)

            s3.upload_file(
                str(source_path),
                BUCKET,
                object_key,
            )

            storage_path = f"s3://{BUCKET}/{object_key}"

            run.add_manifest(
                dataset_name,
                filename,
                row_count,
                storage_path,
                checksum,
            )

            print(
                f"{dataset_name}: "
                f"{row_count:,} rows → {storage_path}"
            )

    print(f"\nBatch {batch_id} completed successfully.")
    print(f"Total rows: {run.records_processed:,}")


if __name__ == "__main__":
    main()
