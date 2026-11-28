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


def start_gold_run(batch_id: str) -> int:
    """Create a metadata record for a Gold execution."""
    query = """
        INSERT INTO gold_batch_runs (
            batch_id,
            status
        )
        VALUES (%s, 'RUNNING')
        RETURNING run_id;
    """

    with psycopg.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DB,
        user=PG_USER,
        password=PG_PASSWORD,
    ) as conn:
        with conn.cursor() as cur:
            cur.execute(query, (batch_id,))
            run_id = cur.fetchone()[0]

    return run_id


def finish_gold_run(
    run_id: int,
    status: str,
    records_processed: int = 0,
    error_message: str | None = None,
) -> None:
    """Record the final status of a Gold execution."""
    if status not in ("SUCCESS", "FAILED"):
        raise ValueError(f"Invalid final status: {status}")

    query = """
        UPDATE gold_batch_runs
        SET status = %s,
            completed_at = CURRENT_TIMESTAMP,
            records_processed = %s,
            error_message = %s
        WHERE run_id = %s;
    """

    with psycopg.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DB,
        user=PG_USER,
        password=PG_PASSWORD,
    ) as conn:
        with conn.cursor() as cur:
            cur.execute(
                query,
                (status, records_processed, error_message, run_id),
            )
            if cur.rowcount != 1:
                raise ValueError(f"Gold run {run_id} was not found.")

def get_latest_successful_gold_run_id() -> int | None:
    query = """
        SELECT run_id
        FROM gold_batch_runs
        WHERE status = 'SUCCESS'
        ORDER BY completed_at DESC, run_id DESC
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