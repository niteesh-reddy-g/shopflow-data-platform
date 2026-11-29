import os
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

import psycopg
from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parents[3] / ".env")


PG_HOST = os.getenv("PG_HOST")
PG_PORT = os.getenv("PG_PORT")
PG_DB = os.getenv("PG_DB")
PG_USER = os.getenv("PG_USER")
PG_PASSWORD = os.getenv("PG_PASSWORD")


def connect() -> psycopg.Connection:
    return psycopg.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DB,
        user=PG_USER,
        password=PG_PASSWORD,
    )


class BatchRun:
    """Handle for an ingestion batch inside `batch_run`."""

    def __init__(self, conn: psycopg.Connection, batch_id: str):
        self._conn = conn
        self.batch_id = batch_id
        self.records_processed = 0

    def add_manifest(
        self,
        dataset_name: str,
        source_file: str,
        row_count: int,
        storage_path: str,
        checksum: str,
    ) -> None:
        self._conn.execute(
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
                self.batch_id,
                dataset_name,
                source_file,
                row_count,
                storage_path,
                checksum,
            ),
        )

        self.records_processed += row_count


@contextmanager
def batch_run(batch_id: str, pipeline_name: str, source_name: str):
    """
    Record an ingestion batch in batch_runs.

    RUNNING is committed on entry. A normal exit marks SUCCESS and
    commits it with the manifests added inside the block. An exception
    discards the manifests, marks FAILED and re-raises.
    """

    with connect() as conn:
        conn.execute(
            """
            INSERT INTO batch_runs (
                batch_id,
                pipeline_name,
                source_name,
                started_at,
                status
            )
            VALUES (%s, %s, %s, %s, 'RUNNING')
            """,
            (
                batch_id,
                pipeline_name,
                source_name,
                datetime.now(UTC),
            ),
        )
        conn.commit()

        run = BatchRun(conn, batch_id)

        try:
            yield run
        except Exception as exc:
            conn.rollback()
            _finish_batch(
                conn, batch_id, "FAILED", 0, failure_message(exc)
            )
            raise

        _finish_batch(conn, batch_id, "SUCCESS", run.records_processed)


def failure_message(exc: BaseException) -> str:
    """Text stored in error_message: the exception type and its message."""
    return f"{type(exc).__name__}: {exc}"[:4000]


def _finish_batch(
    conn: psycopg.Connection,
    batch_id: str,
    status: str,
    records_processed: int,
    error_message: str | None = None,
) -> None:
    conn.execute(
        """
        UPDATE batch_runs
        SET completed_at = %s,
            status = %s,
            records_processed = %s,
            error_message = %s
        WHERE batch_id = %s
        """,
        (
            datetime.now(UTC),
            status,
            records_processed,
            error_message,
            batch_id,
        ),
    )
    conn.commit()


class StageRun:
    """Handle for a stage inside `stage_run`."""

    def __init__(self) -> None:
        self.records_processed: int | None = None


@contextmanager
def stage_run(stage: str, batch_id: str, gold_run_id: int | None = None):
    """
    Record a Silver or warehouse-load execution in pipeline_stage_runs.

    Same contract as `batch_run`: RUNNING is committed on entry, a
    normal exit marks SUCCESS, an exception marks FAILED with the
    reason and re-raises.
    """

    with connect() as conn:
        stage_run_id = conn.execute(
            """
            INSERT INTO pipeline_stage_runs (stage, batch_id, gold_run_id)
            VALUES (%s, %s, %s)
            RETURNING stage_run_id
            """,
            (stage, batch_id, gold_run_id),
        ).fetchone()[0]
        conn.commit()

        run = StageRun()

        try:
            yield run
        except Exception as exc:
            _finish_stage(
                conn, stage_run_id, "FAILED", None, failure_message(exc)
            )
            raise

        _finish_stage(
            conn, stage_run_id, "SUCCESS", run.records_processed, None
        )


def _finish_stage(
    conn: psycopg.Connection,
    stage_run_id: int,
    status: str,
    records_processed: int | None,
    error_message: str | None,
) -> None:
    conn.execute(
        """
        UPDATE pipeline_stage_runs
        SET completed_at = CURRENT_TIMESTAMP,
            status = %s,
            records_processed = %s,
            error_message = %s
        WHERE stage_run_id = %s
        """,
        (status, records_processed, error_message, stage_run_id),
    )
    conn.commit()


def get_latest_successful_batch_id() -> str | None:

    query = """
        SELECT batch_id
        FROM batch_runs
        WHERE pipeline_name = 'olist_batch_ingestion'
          AND status = 'SUCCESS'
        ORDER BY completed_at DESC
        LIMIT 1;
    """

    with connect() as conn:
        result = conn.execute(query).fetchone()

    return result[0] if result else None


def resolve_batch_id() -> str | None:
    """
    Batch a stage should process: the one the orchestrator pinned in
    SHOPFLOW_BATCH_ID, otherwise the latest successful batch. Pinning
    keeps Silver and Gold on the same batch if an ingestion finishes
    between them.
    """

    return os.getenv("SHOPFLOW_BATCH_ID") or get_latest_successful_batch_id()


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

    with connect() as conn:
        run_id = conn.execute(query, (batch_id,)).fetchone()[0]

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

    with connect() as conn:
        cur = conn.execute(
            query,
            (status, records_processed, error_message, run_id),
        )
        if cur.rowcount != 1:
            raise ValueError(f"Gold run {run_id} was not found.")


def get_latest_successful_gold_run() -> tuple[int, str] | None:
    """Return (run_id, batch_id) of the latest successful Gold run."""
    query = """
        SELECT run_id, batch_id
        FROM gold_batch_runs
        WHERE status = 'SUCCESS'
          AND completed_at IS NOT NULL
        ORDER BY completed_at DESC, run_id DESC
        LIMIT 1;
    """

    with connect() as conn:
        row = conn.execute(query).fetchone()

    return (row[0], row[1]) if row else None


def get_latest_successful_gold_run_id() -> int | None:
    latest = get_latest_successful_gold_run()

    return latest[0] if latest else None
