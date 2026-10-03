import os
from pathlib import Path

import psycopg
from dotenv import load_dotenv


load_dotenv(Path(__file__).resolve().parents[3] / ".env")


PG_HOST = os.getenv("PG_HOST")
PG_PORT = os.getenv("PG_PORT")
PG_DB = os.getenv("PG_DB")
PG_USER = os.getenv("PG_USER")
PG_PASSWORD = os.getenv("PG_PASSWORD")


def get_latest_successful_batch_id() -> str:

    query = """
        SELECT batch_id
        FROM batch_runs
        WHERE pipeline_name = 'olist_batch_ingestion'
          AND status = 'SUCCESS'
        ORDER BY completed_at DESC
        LIMIT 1;
    """

    with psycopg.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DB,
        user=PG_USER,
        password=PG_PASSWORD,
    ) as conn:

        with conn.cursor() as cur:
            cur.execute(query)
            result = cur.fetchone()

    return result[0] if result else None
