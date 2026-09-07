import json
import time
from datetime import datetime
import psycopg as db
import boto3
import requests


API_URL = "http://localhost:8000/orders"
MINIO_ENDPOINT = "http://localhost:9000"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"
BUCKET_NAME = "shopflow"

MAX_RETRIES = 2
RETRY_DELAY = 5
REQUEST_TIMEOUT = 3
POLL_INTERVAL = 3


def fetch_orders():
    """Fetch orders from the source API."""
    try:
        watermark = get_watermark()
        if watermark is None:
            response = requests.get(
                API_URL,
                timeout=REQUEST_TIMEOUT,
            )
        else:
            last_updated_at, last_order_id = watermark
            response = requests.get(
                            API_URL,
                            timeout=REQUEST_TIMEOUT,
                            params={'updated_since': last_updated_at}
            )

        response.raise_for_status()

        orders = response.json()

        if last_updated_at and last_order_id:
            orders = [order for order in orders if datetime.fromisoformat(order['updated_at'])>last_updated_at
                      or (datetime.fromisoformat(order['updated_at']) == last_updated_at and order['order_id'] > last_order_id)]

        if not orders:
            # raise ValueError("API returned no orders")
            print("No new or updated orders.")
            return []

        print(f"Fetched {len(orders)} orders")
        return orders

    except requests.RequestException as e:
        print(f"API request failed: {e}")
        return None

    except ValueError as e:
        print(f"Invalid API response: {e}")
        return None


def generate_ingestion_metadata():
    """Generate metadata for this ingestion run."""
    now = datetime.now()

    timestamp = now.strftime("%Y%m%dT%H%M%S")
    ingestion_date = now.strftime("%Y-%m-%d")

    return timestamp, ingestion_date


def create_minio_client():
    """Create an S3 client connected to MinIO."""
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY
    )


def upload_to_minio(orders, timestamp, ingestion_date):
    """Upload raw orders JSON to MinIO."""

    client = create_minio_client()

    object_key = (
        f"orders/"
        f"ingestion_date={ingestion_date}/"
        f"{timestamp}.json"
    )

    json_data = json.dumps(orders, indent=2)

    try:
        client.put_object(
            Bucket=BUCKET_NAME,
            Key=object_key,
            Body=json_data.encode("utf-8"),
            ContentType="application/json"
        )

        print(
            f"Successfully uploaded "
            f"s3://{BUCKET_NAME}/{object_key}"
        )

        return True

    except Exception as e:
        print(f"MinIO upload failed: {e}")
        return False


def fetch_with_retry():
    """Fetch orders with retries."""

    for attempt in range(1, MAX_RETRIES + 2):

        print(f"Fetching orders (attempt {attempt})")

        orders = fetch_orders()

        if orders is not None:
            return orders

        if attempt <= MAX_RETRIES:
            print(f"Retrying in {RETRY_DELAY} seconds...")
            time.sleep(RETRY_DELAY)

    return None


def upload_with_retry(orders, timestamp, ingestion_date):
    """Upload orders to MinIO with retries."""

    for attempt in range(1, MAX_RETRIES + 2):

        print(f"Uploading to MinIO (attempt {attempt})")

        success = upload_to_minio(
            orders,
            timestamp,
            ingestion_date
        )

        if success:
            return True

        if attempt <= MAX_RETRIES:
            print(f"Retrying in {RETRY_DELAY} seconds...")
            time.sleep(RETRY_DELAY)

    return False


def get_watermark():
    conn_string = "dbname='postgres' user='postgres' password='Niteesh@2004@postgres' host='localhost' port='5432'"

    with db.connect(conn_string) as conn:
        with conn.cursor() as cur:
            cur.execute("select last_updated_at, last_order_id from stream_ingestion_state where source='orders';")
            result = cur.fetchone()
            if result is None:
                return None
            return result


def update_watermark(orders):
    latest = max(
        orders,
        key=lambda x: (x["updated_at"], x["order_id"])
    )

    latest_updated_at = latest["updated_at"]
    latest_order_id = latest["order_id"]

    conn_string = "dbname='postgres' user='postgres' password='Niteesh@2004@postgres' host='localhost' port='5432'"
    with db.connect(conn_string) as conn:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE stream_ingestion_state
                SET last_updated_at = %s,
                    last_order_id = %s,
                    last_run_at = NOW(),
                    status = 'success'
                WHERE source = 'orders';
            """, (latest_updated_at, latest_order_id))            
        conn.commit()


def main():

    while True:
        # 1. Extract
        orders = fetch_with_retry()

        if orders is None:
            print("Order ingestion failed: unable to fetch data")
            time.sleep(POLL_INTERVAL)
            continue
        if not orders:
            print("Nothing to ingest.")
            time.sleep(POLL_INTERVAL)
            continue

        # 2. Generate ingestion metadata
        timestamp, ingestion_date = generate_ingestion_metadata()

        print(
            f"Ingestion run: {timestamp}"
        )

        # 3. Load raw data into MinIO
        success = upload_with_retry(
            orders,
            timestamp,
            ingestion_date
        )

        if not success:
            print("Order ingestion failed: unable to upload to MinIO")
            time.sleep(POLL_INTERVAL)
            continue

        print("Order ingestion completed successfully.")

        update_watermark(orders)

        time.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    main()