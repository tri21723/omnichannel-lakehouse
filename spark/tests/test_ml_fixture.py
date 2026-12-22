"""Unit-level contracts for the local return-risk fixture."""

import json

import pytest

from spark.jobs import prepare_fixture as job
from spark.lib import fixture_contract as f
from spark.lib.dp3_publish import record_scopes


def publication():
    meta = {"table_dates": {}}
    for names, days in ((f.FEATURES, f.DAYS), ([f.LABEL], f.LABELS)):
        record_scopes(meta, names, days, "pin", 14, "full")
        for name in names:
            meta["table_dates"]["lh.gold." + name] = list(days)
    return meta


def test_frozen_training_dates():
    assert len(f.DAYS) == 120
    assert f.DAYS[29] == "2026-01-30"
    assert f.LABELS == ["2026-03-12", "2026-04-02", "2026-04-30"]
    assert f.SIZES == (7, 30, 60, 120)
    f.check_dates(publication(), "pin")


@pytest.mark.parametrize("bad", ["policy", "horizon_days", "gold_publication_id"])
def test_reject_stale_label_provenance(bad):
    meta = publication()
    meta["table_date_provenance"]["lh.gold." + f.LABEL][f.LABELS[1]][bad] = "old"
    with pytest.raises(ValueError):
        f.check_dates(meta, "pin")


def test_missing_d_minus_one():
    meta = publication()
    meta["table_dates"]["lh.gold." + f.FEATURES[1]].remove(f.DAYS[29])
    with pytest.raises(ValueError):
        f.check_dates(meta, "pin")


def test_window_exact_utc():
    meta = dict(
        gold_publication_id="pin",
        run_date="2026-04-30",
        window_start="2026-04-01T00:00:00+00:00",
        window_end="2026-05-01T00:00:00+00:00",
        tables={"warehouse.fact_orders": {"rows": 6000}},
    )
    f.check_export(meta, "pin")
    meta["window_start"] = "2026-04-01T01:00:00+00:00"
    with pytest.raises(ValueError):
        f.check_export(meta, "pin")


def test_archive_integrity(tmp_path, monkeypatch):
    monkeypatch.setattr(f, "ROOT", tmp_path / "ml")
    folder = tmp_path / "gold" / "publication"
    folder.mkdir(parents=True)
    data = {"status": "completed", "runs": {}}
    archive = folder / f"publication-{f.digest(data)}.json"
    archive.write_text(json.dumps(data))
    (folder / "ledger.json").write_text(json.dumps(data))
    assert f.ledger("gold") == data
    archive.write_text("{}")
    with pytest.raises(ValueError):
        f.ledger("gold")


def test_resume_does_not_republish_previous_runs(monkeypatch):
    runs = {r: {"tables": ["lh.gold." + n for n in (*f.FEATURES, f.LABEL)]} for r in f.BASE}
    calls = []
    monkeypatch.setattr(job, "ledger", lambda layer: {"runs": runs})
    monkeypatch.setattr(job, "submit", lambda step, run: calls.append((step, run)))
    job.outputs(list(f.BASE))
    assert not calls
    runs[f.ML] = {"tables": ["lh.gold." + n for n in f.FEATURES]}
    job.outputs([f.ML])
    assert calls == [("labels", f.ML)]


def test_preexisting_ml_without_baseline_fails_closed(monkeypatch, tmp_path):
    monkeypatch.setattr(job, "ROOT", tmp_path)
    monkeypatch.setattr(
        job, "ledger", lambda layer: {"slices": {"a": {"selection": {"run_id": f.ML}}}}
    )
    with pytest.raises(ValueError, match="baseline"):
        job.prepare_gold()
