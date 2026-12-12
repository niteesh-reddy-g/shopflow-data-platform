import uuid

import psycopg
import pytest

from transformation.common import database
from transformation.common.database import stage_run


@pytest.fixture
def batch_id():
    try:
        database.connect().close()
    except psycopg.OperationalError as exc:
        pytest.skip(f"Postgres not reachable: {exc}")

    value = f"TEST_{uuid.uuid4().hex[:12]}"

    with database.connect() as conn:
        conn.execute(
            "INSERT INTO batch_runs (batch_id, pipeline_name, source_name, "
            "started_at, status) "
            "VALUES (%s, 'pytest_stage_run', 'test', now(), 'SUCCESS')",
            (value,),
        )

    yield value

    with database.connect() as conn:
        conn.execute(
            "DELETE FROM pipeline_stage_runs WHERE batch_id = %s", (value,)
        )
        conn.execute("DELETE FROM batch_runs WHERE batch_id = %s", (value,))


def stage_rows(batch_id):
    with database.connect() as conn:
        return conn.execute(
            "SELECT stage, status, records_processed, completed_at, "
            "error_message FROM pipeline_stage_runs WHERE batch_id = %s",
            (batch_id,),
        ).fetchall()


def test_running_row_is_visible_inside_the_block(batch_id):
    with stage_run("SILVER", batch_id):
        assert stage_rows(batch_id)[0][:2] == ("SILVER", "RUNNING")


def test_success_records_the_count(batch_id):
    with stage_run("WAREHOUSE_LOAD", batch_id) as stage:
        stage.records_processed = 42

    [(stage_name, status, records, completed_at, error)] = stage_rows(
        batch_id
    )

    assert (stage_name, status, records) == ("WAREHOUSE_LOAD", "SUCCESS", 42)
    assert completed_at is not None
    assert error is None


def test_failure_records_the_reason_and_reraises(batch_id):
    with (
        pytest.raises(ValueError, match="bad schema"),
        stage_run("SILVER", batch_id),
    ):
        raise ValueError("bad schema")

    [(_, status, records, completed_at, error)] = stage_rows(batch_id)

    assert status == "FAILED"
    assert records is None
    assert completed_at is not None
    assert error == "ValueError: bad schema"
