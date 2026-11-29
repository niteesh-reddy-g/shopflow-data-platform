import uuid

import psycopg
import pytest

from transformation.common import database
from transformation.common.database import batch_run

PIPELINE = "pytest_batch_run"


@pytest.fixture
def batch_id():
    try:
        database.connect().close()
    except psycopg.OperationalError as exc:
        pytest.skip(f"Postgres not reachable: {exc}")

    value = f"TEST_{uuid.uuid4().hex[:12]}"

    yield value

    with database.connect() as conn:
        conn.execute(
            "DELETE FROM ingestion_manifests WHERE batch_id = %s", (value,)
        )
        conn.execute("DELETE FROM batch_runs WHERE batch_id = %s", (value,))


def run_row(batch_id):
    with database.connect() as conn:
        return conn.execute(
            "SELECT status, records_processed, completed_at, error_message "
            "FROM batch_runs WHERE batch_id = %s",
            (batch_id,),
        ).fetchone()


def manifest_count(batch_id):
    with database.connect() as conn:
        return conn.execute(
            "SELECT count(*) FROM ingestion_manifests WHERE batch_id = %s",
            (batch_id,),
        ).fetchone()[0]


def test_running_row_is_visible_inside_the_block(batch_id):
    with batch_run(batch_id, PIPELINE, "test"):
        assert run_row(batch_id)[0] == "RUNNING"


def test_success_commits_manifests_and_totals(batch_id):
    with batch_run(batch_id, PIPELINE, "test") as run:
        run.add_manifest("orders", "o.csv", 10, "s3://b/o.csv", "abc")
        run.add_manifest("customers", "c.csv", 5, "s3://b/c.csv", "def")

    status, records, completed_at, error = run_row(batch_id)

    assert status == "SUCCESS"
    assert records == 15
    assert completed_at is not None
    assert error is None
    assert manifest_count(batch_id) == 2


def test_failure_marks_failed_and_discards_manifests(batch_id):
    with (
        pytest.raises(RuntimeError, match="boom"),
        batch_run(batch_id, PIPELINE, "test") as run,
    ):
        run.add_manifest("orders", "o.csv", 10, "s3://b/o.csv", "abc")
        raise RuntimeError("boom")

    status, records, completed_at, error = run_row(batch_id)

    assert status == "FAILED"
    assert records == 0
    assert completed_at is not None
    assert error == "RuntimeError: boom"
    assert manifest_count(batch_id) == 0
