"""DP5 is optional before publication, mandatory and pinned afterwards."""

import json
import re
from pathlib import Path

import pytest
from assertions.lineage_g1 import evaluate
from lineage import jobs, model, risk
from lineage.emit_lineage import load
from metadata.apply import load as metadata
from metadata.apply import plan


def save(path, obj):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj))


def publish(root, prefix):
    run = "abcd"
    snapshots = {
        name: i + 1 for i, name in enumerate(sorted(set(model.RISK_INPUTS + model.TRAIN_INPUTS)))
    }
    pins = {}
    for layer in ("dp3", "gold"):
        tables = {
            "lh.gold." + t: {"snapshot": v}
            for t, v in snapshots.items()
            if (layer == "dp3") == t.startswith(("feat_", "lbl_"))
        }
        ledger = dict(status="completed", tables=tables, runs={run: {}})
        pins[layer] = risk.digest(ledger, False)
        folder = root / layer / "publication"
        save(folder / "ledger.json", ledger)
        save(folder / f"publication-{pins[layer]}.json", ledger)
    meta = dict(run_date="2026-04-30", gold_publication_id=pins["gold"])
    save(root / "warehouse/export/ledger.json", dict(runs={run: meta}))
    save(root / "silver/publication/ledger.json", {})
    training = dict(pins, dataset=run, snapshots={t: snapshots[t] for t in model.TRAIN_INPUTS})
    pins.update(
        run=run,
        day=meta["run_date"],
        dp4=risk.digest(meta),
        snapshots={t: snapshots[t] for t in model.RISK_INPUTS},
        model=dict(training=training, version="1", run_id="a" * 32, sha256="f" * 64),
    )
    pid = risk.digest(pins)
    record = dict(status="completed", publication_id=pid, snapshot=88, pins=pins)
    folder = root / "ml/scoring" / prefix
    save(folder / "ledger.json", dict(status="completed", runs={run: record}))
    save(folder / f"publication-{pid}.json", record)
    return folder


def test_empty_and_ddl_only(tmp_path):
    assert load(tmp_path) == {}
    targets = set(model.risk_edges()) | set(model.risk_edges("candidate_"))
    assert not any(c["failed"] for c in evaluate(targets, {}, load(tmp_path), True))
    assert any(c["failed"] for c in evaluate(targets, model.risk_edges(), {}, True))


@pytest.mark.parametrize("prefix", ["", "candidate"])
def test_completed_replay_and_conflict(tmp_path, prefix):
    folder = publish(tmp_path, prefix)
    edges = load(tmp_path)
    assert load(tmp_path) == edges
    label = model.iceberg("lh.gold.lbl_order_return")
    pred = model.iceberg("lh.gold." + ("candidate_" if prefix else "") + model.PREDICTION)
    assert len(edges[pred]) == 6 and label not in edges[pred]
    train, score = jobs.risk_jobs(risk.publications(tmp_path))[0]["tasks"]
    assert label in train["inputs"] and label not in score["inputs"]
    assert score["properties"]["prediction_snapshot"] == "88"
    state = json.loads((folder / "ledger.json").read_text())
    state["runs"]["abcd"]["pins"]["model"]["version"] = "2"
    save(folder / "ledger.json", state)
    with pytest.raises(ValueError, match="publication"):
        load(tmp_path)


def test_g1_indirect_silver_and_missing_prediction(tmp_path):
    publish(tmp_path, "")
    expected = load(tmp_path)
    pred = model.iceberg("lh.gold." + model.PREDICTION)
    expected[model.iceberg("lh.gold.fact_orders")] = {model.iceberg("lh.silver.orders")}
    catalog = set(expected)

    def check(live):
        return {c["check"] for c in evaluate(catalog, live, expected, True) if c["failed"]}

    assert "risk_reaches_silver" not in check(expected)
    assert {"risk_score_inputs", "ledger_edges_present"} <= check({**expected, pred: set()})


def test_reviewed_column_classification():
    spec = metadata()
    root = Path(__file__).resolve().parents[2] / "sql"
    for path in (root / "postgres/004_return_risk.sql", root / "iceberg/return_risk_contract.sql"):
        for table, body in re.findall(r"EXISTS [\w.]+\.(\w+) \((.*?)\n\)", path.read_text(), re.S):
            for prefix in ("", "candidate_"):
                name = (
                    (
                        "iceberg:gold."
                        if path.parent.name == "iceberg"
                        else "postgres:sources.warehouse."
                    )
                    + prefix
                    + table
                )
                item = plan(spec, [name])[name]
                assert item["domain"] == "returns" and "gold" in item["tags"]
                assert "Return risk" in item["terms"] and item["description"]
                fields = re.findall(r"^    ([a-z_0-9]+) [A-Z]", body, re.M)
                assert set(item["columns"]) == set(fields)
                assert all(t.split(" - ")[0] in spec["tags"] for t in item["columns"].values())
