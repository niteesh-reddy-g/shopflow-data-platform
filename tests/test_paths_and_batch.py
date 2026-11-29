from transformation.common import database, paths


def test_bronze_path_is_the_object_key_under_the_bucket():
    key = paths.bronze_object_key("20260101T000000Z", "orders", "o.csv")

    assert key == "bronze/olist/batch_id=20260101T000000Z/orders/o.csv"
    assert paths.bronze_path("20260101T000000Z", "orders", "o.csv") == (
        f"s3a://{paths.BUCKET}/{key}"
    )


def test_resolve_batch_id_prefers_the_pinned_batch(monkeypatch):
    monkeypatch.setenv("SHOPFLOW_BATCH_ID", "PINNED")
    monkeypatch.setattr(
        database, "get_latest_successful_batch_id", lambda: "LATEST"
    )

    assert database.resolve_batch_id() == "PINNED"


def test_resolve_batch_id_falls_back_to_latest(monkeypatch):
    monkeypatch.delenv("SHOPFLOW_BATCH_ID", raising=False)
    monkeypatch.setattr(
        database, "get_latest_successful_batch_id", lambda: "LATEST"
    )

    assert database.resolve_batch_id() == "LATEST"
