import os

BUCKET = os.getenv("BUCKET", "shopflow")

def bronze_object_key(batch_id: str, dataset: str, filename: str) -> str:
    return (
        f"bronze/olist/"
        f"batch_id={batch_id}/{dataset}/{filename}"
    )

def bronze_path(batch_id: str, dataset: str, filename: str) -> str:
    return f"s3a://{BUCKET}/{bronze_object_key(batch_id, dataset, filename)}"

def silver_path(batch_id: str, dataset: str) -> str:
    return (
        f"s3a://{BUCKET}/silver/olist/"
        f"{dataset}/batch_id={batch_id}"
    )
