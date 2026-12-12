import pytest

from transformation.gold.quality import (
    validate_foreign_key,
    validate_not_null,
    validate_row_count,
    validate_unique_key,
)


def frame(spark, rows, columns):
    return spark.createDataFrame(rows, columns)


def test_unique_key_passes_on_unique_rows(spark):
    df = frame(spark, [(1, "a"), (2, "a")], ["id", "grp"])

    validate_unique_key(df, ["id"])
    validate_unique_key(df, ["id", "grp"])


def test_unique_key_fails_on_duplicate(spark):
    df = frame(spark, [(1, "a"), (1, "b")], ["id", "grp"])

    with pytest.raises(ValueError, match="Duplicate key"):
        validate_unique_key(df, ["id"])


def test_unique_key_treats_null_keys_as_duplicates(spark):
    df = frame(spark, [(None, "a"), (None, "b")], "id int, grp string")

    with pytest.raises(ValueError, match="Duplicate key"):
        validate_unique_key(df, ["id"])


def test_unique_key_with_a_column_named_count(spark):
    df = frame(spark, [(1,), (1,)], ["count"])

    with pytest.raises(ValueError, match="Duplicate key"):
        validate_unique_key(df, ["count"])


def test_not_null_passes_and_reports_first_bad_column(spark):
    ok = frame(spark, [(1, 2)], ["a", "b"])
    validate_not_null(ok, ["a", "b"])

    bad = frame(spark, [(1, None), (None, None)], "a int, b int")
    with pytest.raises(ValueError, match="a contains 1 NULL"):
        validate_not_null(bad, ["a", "b"])

    only_b = frame(spark, [(1, None), (2, None)], "a int, b int")
    with pytest.raises(ValueError, match="b contains 2 NULL"):
        validate_not_null(only_b, ["a", "b"])


def test_not_null_on_empty_frame_passes(spark):
    empty = frame(spark, [], "a int")

    validate_not_null(empty, ["a"])


def test_row_count_minimum(spark):
    df = frame(spark, [(1,), (2,)], ["a"])
    validate_row_count(df)
    validate_row_count(df, minimum_rows=2)

    with pytest.raises(ValueError, match="Row count 2 is below minimum 3"):
        validate_row_count(df, minimum_rows=3)

    with pytest.raises(ValueError, match="Row count 0 is below minimum 1"):
        validate_row_count(frame(spark, [], "a int"))


def test_foreign_key_ignores_nulls_and_flags_orphans(spark):
    dim = frame(spark, [(1,), (2,)], ["k"])

    ok = frame(spark, [(1,), (None,)], "fk int")
    validate_foreign_key(ok, "fk", dim, "k")

    bad = frame(spark, [(1,), (9,)], "fk int")
    with pytest.raises(ValueError, match="fk contains 1 invalid"):
        validate_foreign_key(bad, "fk", dim, "k")
