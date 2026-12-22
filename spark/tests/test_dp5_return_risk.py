"""DP5 boundaries independent of a running warehouse or model registry."""

import json
from datetime import UTC, datetime
from unittest.mock import Mock

import pytest

from spark.lib import return_risk_jdbc as jdbc
from spark.lib.return_risk import (
    digest,
    evidence,
    exposure,
    operational,
    prediction_key,
)
from spark.lib.return_risk_input import FIELDS, source_pins
from spark.lib.return_risk_publish import InterruptedPublication, mirror

ORDER = dict(order_ts="2026-02-05T00:00:00Z", status="confirmed", is_deleted=False)
CUTOFF = datetime(2026, 2, 15, tzinfo=UTC)


def test_immature_return_excluded_from_queue():
    early = "2026-02-08"
    assert operational(ORDER, CUTOFF, early) == (False, "RETURNED")
    assert operational(ORDER, CUTOFF, CUTOFF) == (False, "OPEN")
    cancelled = dict(ORDER, status="Cancelled")
    assert operational(cancelled, CUTOFF, early)[1] == "CANCELLED"
    assert operational(dict(cancelled, is_deleted=True), CUTOFF, early)[1] == "DELETED"
    with pytest.raises(ValueError, match="before order"):
        operational(ORDER, CUTOFF, "2026-02-04")


def test_horizon_inclusive_and_cutoff_exclusive():
    due = datetime(2026, 2, 19, tzinfo=UTC)
    after = datetime(2026, 2, 20, tzinfo=UTC)
    assert operational(ORDER, due, due) == (False, "OPEN")
    assert operational(ORDER, after, due) == (True, "RETURNED")
    assert operational(ORDER, after, "2026-02-19T00:00:01Z") == (True, "CLOSED_NO_RETURN")
    with pytest.raises(ValueError, match="Future order"):
        operational(ORDER, datetime(2026, 2, 5, tzinfo=UTC))


def test_money_rounds_once():
    assert exposure("0.12345", "10000") == ("0.1235", "1234.50")
    assert exposure(0.5, "0.01") == ("0.5000", "0.01")
    for pair in [(1.01, 1), (-0.1, 0), (0, -1)]:
        with pytest.raises(ValueError):
            exposure(*pair)


def test_prediction_identity_and_content():
    row = dict(
        _dataset_run_id="r",
        channel="x",
        order_id="1",
        scoring_as_of_date="2026-04-30",
        _model_name="model",
        _model_version="1",
        _feature_policy_version="v1",
    )
    assert prediction_key(row) == digest(list(row.values()))
    for key in row:
        assert prediction_key(row) != prediction_key({**row, key: "other"})
    v2 = dict(row, _model_version="2")
    assert evidence([row, v2]) == evidence([v2, row])
    assert evidence([row, row]) != evidence([row])


def test_scoring_has_no_label_dependency_and_rejects_wrong_window(monkeypatch):
    assert len(FIELDS) == 6 and "fact_returns" in FIELDS
    assert not any(name.startswith("lbl_") for name in FIELDS)
    monkeypatch.setattr("spark.lib.return_risk_input.compute_export_id", lambda _: "g")
    with pytest.raises(ValueError, match="DP4"):
        source_pins(
            "r",
            "2026-04-30",
            dict(runs={"r": {}}),
            {},
            dict(runs={"r": dict(gold_publication_id="g", run_date="2026-05-01")}),
        )


def test_ledger_recovery_preserves_other_runs(tmp_path):
    rec = dict(publication_id="a", pins=dict(run="one"))
    other = dict(publication_id="b", pins=dict(run="two"))
    mirror(tmp_path, rec)
    mirror(tmp_path, other)
    path = tmp_path / "ledger.json"
    before = path.stat().st_mtime_ns
    mirror(tmp_path, rec)
    assert path.stat().st_mtime_ns == before
    assert json.loads(path.read_text())["runs"] == {"one": rec, "two": other}
    with pytest.raises(ValueError, match="archive"):
        mirror(tmp_path, dict(rec, snapshot=2))


def test_jdbc_rolls_back_on_interruption(monkeypatch):
    conn = Mock()
    conn.isClosed.return_value = False
    monkeypatch.setattr(jdbc, "writer_connection", lambda *a, **kw: conn)
    with pytest.raises(InterruptedPublication):
        with jdbc.transaction(None):
            raise InterruptedPublication("before_warehouse_commit")
    conn.commit.assert_not_called()
    conn.rollback.assert_called_once()
    conn.close.assert_called_once()


def test_dp4_pin_checked_under_lock(monkeypatch):
    read = Mock(return_value=json.dumps({"runs": {"r": {"id": "changed"}}}))
    monkeypatch.setattr(jdbc, "execute", read)
    with pytest.raises(ValueError, match="DP4 changed"):
        jdbc.dp4_pin(None, dict(run="r", dp4=digest({"id": "old"})), lock=True)
    assert read.call_args.args[1].endswith("FOR UPDATE")


def test_restart_with_removed_alias_and_missing_ledger(tmp_path, monkeypatch):
    from contextlib import nullcontext
    from types import SimpleNamespace

    from spark.lib import return_risk_publish as dp5

    args = SimpleNamespace(
        run_id="r",
        run_date="2026-04-30",
        model_version="1",
        model_alias="probe",
        verify=False,
        mode="incremental",
    )
    inputs = {"run": "r", "day": args.run_date, "dp4": "p"}
    database = {}
    events = []
    model = {"version": "1", "name": "model"}

    def resolve(action, folder, version, alias):
        assert (action, version, alias) == ("resolve", "1", "probe")
        events.append(action)
        (folder / "model.json").write_text(json.dumps(model))

    def publish(spark, record, payload, fault, verify_only=False):
        if verify_only:
            assert record == database["ledger"]
            return
        fault("before_warehouse_commit")
        events.append("commit")
        database.update(ledger=record, scoring_as_of_date=args.run_date, _model_version="1")
        fault("warehouse_committed")

    def merge(spark, pins, payload, expected, fault):
        if "merge" not in events:
            events.append("merge")
        fault("iceberg_committed")
        return 42

    for key, value in dict(
        transaction=lambda *a, **kw: nullcontext(),
        dp4_pin=lambda *a: None,
        state=lambda *a: database or None,
        worker=resolve,
        materialize=lambda *a: {},
        reconcile=lambda *a: {"tables": {dp5.PRED: evidence([])}},
        commit_iceberg=merge,
        publish=publish,
        scope=lambda *a: [],
        snapshot=lambda *a: 42,
    ).items():
        monkeypatch.setattr(dp5, key, value)
    for stage in dp5.BOUNDARIES:
        with pytest.raises(InterruptedPublication, match=stage):
            dp5.run(None, args, inputs, {}, tmp_path, fail_after=stage)
        args.model_alias = "removed"
    assert not (tmp_path / "ledger.json").exists()
    record = dp5.run(None, args, inputs, {}, tmp_path)
    assert record == database["ledger"]
    assert events == ["resolve", "merge", "commit"]
    with pytest.raises(ValueError, match="Conflicting attempt"):
        dp5.run(None, args, dict(inputs, dp4="changed"), {}, tmp_path)


@pytest.mark.parametrize("prepared", [False, True])
def test_replay_after_other_run_backfill(tmp_path, monkeypatch, prepared):
    from types import SimpleNamespace

    from spark.lib import return_risk_input as inputs

    args = SimpleNamespace(run_id="ml", run_date="2026-04-30", model_version="1")
    meta = dict(gold_publication_id="a" * 64)
    pins = dict(
        run="ml",
        day=args.run_date,
        model=dict(version="1"),
        gold="a" * 64,
        dp3="b" * 64,
        dp4=digest(meta),
    )
    record = dict(publication_id=digest(pins), pins=pins)
    monkeypatch.setattr(inputs, "ledger", lambda layer, pin=None: pin or "advanced")
    assert inputs.replay_sources(tmp_path, args, meta)["gold"] == "advanced"
    if prepared:
        folder = tmp_path / "attempts" / digest(["ml", args.run_date, "1"])
        folder.mkdir(parents=True)
        (folder / "attempt.json").write_text(json.dumps(record))
    else:
        mirror(tmp_path, record)
    assert inputs.replay_sources(tmp_path, args, meta) == dict(gold=pins["gold"], dp3=pins["dp3"])
    with pytest.raises(ValueError, match="DP4"):
        inputs.replay_sources(tmp_path, args, dict(meta, updated_at="changed"))
