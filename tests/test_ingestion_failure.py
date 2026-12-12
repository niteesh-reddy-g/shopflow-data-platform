import importlib
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

import psycopg
import pytest
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]


def connect():
    try:
        return psycopg.connect(
            host=os.environ["PG_HOST"],
            port=os.environ["PG_PORT"],
            dbname=os.environ["PG_DB"],
            user=os.environ["PG_USER"],
            password=os.environ["PG_PASSWORD"],
            connect_timeout=3,
        )
    except (KeyError, psycopg.OperationalError) as exc:
        pytest.skip(f"Postgres not reachable: {exc}")


@pytest.fixture
def ingest():
    load_dotenv(ROOT / ".env")
    module = importlib.import_module("ingestion.ingest_olist")
    # The module reads PG_* at import; reload so .env is picked up.
    return importlib.reload(module)


def test_failed_ingestion_is_recorded_as_failed(ingest, monkeypatch, tmp_path):
    monkeypatch.setattr(ingest, "DATA_DIR", tmp_path)  # no CSVs
    monkeypatch.setattr(ingest, "get_s3_client", lambda: object())

    started_after = datetime.now(UTC) - timedelta(seconds=1)

    connect().close()  # skip early if Postgres is down

    try:
        with pytest.raises(FileNotFoundError):
            ingest.main()

        with connect() as conn:
            rows = conn.execute(
                """
                SELECT batch_id, status, error_message
                FROM batch_runs
                WHERE pipeline_name = 'olist_batch_ingestion'
                  AND started_at >= %s
                """,
                (started_after,),
            ).fetchall()

        statuses = [status for _, status, _ in rows]
        errors = [error for _, _, error in rows]
    finally:
        with connect() as conn:
            conn.execute(
                "DELETE FROM ingestion_manifests WHERE batch_id IN ("
                "SELECT batch_id FROM batch_runs "
                "WHERE pipeline_name = 'olist_batch_ingestion' "
                "AND started_at >= %s AND status <> 'SUCCESS')",
                (started_after,),
            )
            conn.execute(
                "DELETE FROM batch_runs "
                "WHERE pipeline_name = 'olist_batch_ingestion' "
                "AND started_at >= %s AND status <> 'SUCCESS'",
                (started_after,),
            )

    assert statuses == ["FAILED"]
    assert "Missing source file" in errors[0]
