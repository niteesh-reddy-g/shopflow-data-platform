import pytest
from pyspark.errors import AnalysisException

from transformation.gold.dimensions import dim_customer
from transformation.gold.snapshot import GOLD_TABLES, GoldSnapshots


def all_tables(spark, marker=1):
    return {
        name: spark.createDataFrame([(marker,)], ["marker"])
        for name in GOLD_TABLES
    }


@pytest.fixture
def snapshots(tmp_path):
    return GoldSnapshots(str(tmp_path))


def test_publish_then_read_back(spark, snapshots):
    snapshots.publish(1, all_tables(spark, marker=7))

    df = snapshots.read(spark, 1, "fact_sales")

    assert df.collect()[0]["marker"] == 7


def test_publish_into_existing_run_fails(spark, snapshots):
    snapshots.publish(1, all_tables(spark))

    with pytest.raises(AnalysisException):
        snapshots.publish(1, all_tables(spark))


def test_publish_requires_exactly_the_gold_tables(spark, snapshots):
    tables = all_tables(spark)
    del tables["dim_date"]

    with pytest.raises(ValueError, match="dim_date"):
        snapshots.publish(1, tables)


def test_unknown_table_is_rejected(snapshots):
    with pytest.raises(ValueError, match="dim_nope"):
        snapshots.path(1, "dim_nope")


def test_path_layout(snapshots):
    assert snapshots.path(12, "dim_customer").endswith(
        "/runs/run_id=12/dim_customer"
    )


def test_customer_history_carries_over_previous_snapshot(
    spark, snapshots, monkeypatch
):
    columns = [
        "customer_id",
        "customer_unique_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state",
    ]
    silver = {}

    def fake_read_silver(_spark, batch_id, dataset):
        return silver[(batch_id, dataset)]

    monkeypatch.setattr(dim_customer, "read_silver", fake_read_silver)

    orders = spark.createDataFrame(
        [("2017-01-01 00:00:00",)], ["order_purchase_timestamp"]
    )

    first, second = "20260101T000000Z", "20260201T000000Z"
    silver[(first, "customers")] = spark.createDataFrame(
        [("c1", "u1", "01000", "sao paulo", "SP")], columns
    )
    silver[(second, "customers")] = spark.createDataFrame(
        [("c1", "u1", "01000", "campinas", "SP")], columns
    )
    silver[(first, "orders")] = orders
    silver[(second, "orders")] = orders

    initial = dim_customer.build_dim_customer(spark, first, previous=None)
    assert initial.count() == 1

    tables = all_tables(spark)
    tables["dim_customer"] = initial
    snapshots.publish(1, tables)

    previous = snapshots.read(spark, 1, "dim_customer")
    rebuilt = dim_customer.build_dim_customer(
        spark, second, previous=previous
    )

    rows = {
        (r["customer_city"], r["is_current"]): r
        for r in rebuilt.collect()
    }
    assert set(rows) == {("sao paulo", False), ("campinas", True)}
    assert rows[("sao paulo", False)]["valid_to"] is not None
    assert rows[("campinas", True)]["valid_to"] is None
