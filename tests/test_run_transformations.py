import pytest

from orchestration import run_transformations


def test_both_stages_get_the_same_pinned_batch(monkeypatch):
    calls = []

    monkeypatch.setattr(
        run_transformations,
        "get_latest_successful_batch_id",
        lambda: "20260101T000000Z",
    )
    monkeypatch.setattr(
        run_transformations.subprocess,
        "run",
        lambda command, **kwargs: calls.append((command, kwargs)),
    )

    run_transformations.main()

    assert len(calls) == 2
    for _, kwargs in calls:
        assert kwargs["env"]["SHOPFLOW_BATCH_ID"] == "20260101T000000Z"
        assert kwargs["check"] is True


def test_no_successful_batch_stops_before_any_stage(monkeypatch):
    calls = []

    monkeypatch.setattr(
        run_transformations, "get_latest_successful_batch_id", lambda: None
    )
    monkeypatch.setattr(
        run_transformations.subprocess,
        "run",
        lambda *args, **kwargs: calls.append(args),
    )

    with pytest.raises(SystemExit):
        run_transformations.main()

    assert calls == []
