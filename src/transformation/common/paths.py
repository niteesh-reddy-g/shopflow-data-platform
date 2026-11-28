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

def gold_dimension_path(
    dimension_name: str,
) -> str:

    return (
        f"s3a://{BUCKET}/gold/"
        f"{dimension_name}"
    )

def gold_run_table_path(run_id: int, table_name: str) -> str:
    return f"s3a://shopflow/gold/runs/run_id={run_id}/{table_name}"