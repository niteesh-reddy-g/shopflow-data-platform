BUCKET = "shopflow"

def bronze_path(batch_id: str, dataset: str, filename: str) -> str:
    return (
        f"s3a://{BUCKET}/bronze/olist/"
        f"batch_id={batch_id}/{dataset}/{filename}"
    )

def silver_path(batch_id: str, dataset: str) -> str:
    return (
        f"s3a://{BUCKET}/silver/olist/"
        f"{dataset}/batch_id={batch_id}"
    )
