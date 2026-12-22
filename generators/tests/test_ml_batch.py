"""Cross-contract regression vectors, measured before M1A at 2f2de4d."""

import json
from collections import Counter
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pytest
from pydantic import ValidationError

from generators.batch.dataset import fingerprint, generate, verify_local
from generators.common.config import GeneratorConfig, read_config
from generators.common.orders import daily_orders
from spark.lib.bronze_input import select_files

ML = Path("generators/fixtures/ml.yaml")


def test_ml_reference_manifest_and_walmart_truth(tmp_path):
    cfg = read_config(ML)
    root = generate(cfg, tmp_path)
    assert fingerprint(root / "stream_manifest.json")["sha256"] == (
        "7a5d1ca5fcbb9ea5a633c7d30dcf9b1e2231549459ef81d474f7873615c1ba4e"
    )
    manifest = verify_local(root)
    assert sum(ch["return_orders"] for ch in manifest["channels"].values()) == 3107
    daily = manifest["channels"]["walmart"]["daily_truth"]
    assert len(daily) == 120
    totals = Counter()
    for counts in daily.values():
        totals.update(counts)
    assert totals == {
        "orders": 4800,
        "order_items": 4800,
        "customers": 4241,
        "products": 2625,
        "returns": 636,
    }


@pytest.mark.parametrize(
    "fixture, run_id, digest",
    [
        (
            "fixtures/bronze",
            "186ae107d0793d2ee237",
            "6d19237f9bfd7daef7e34fd92accf0caf8e8b8a3b3b5f13438157d6819c84190",
        ),
        (
            "fixtures/orchestration",
            "5f552019ee41c24af95f",
            "b36f2dba9d88fa401c1da3f971ed33bd2a69986683fcce55c08a1e01a286cabe",
        ),
        (
            "config",
            "b1e64afaff0176de180a",
            "5902ef0c81136a64ec40c38f2634d6c249904e8a14bc698d3b103d4fd3a626af",
        ),
    ],
)
def test_v1_manifest_and_all_file_checksums(tmp_path, fixture, run_id, digest):
    cfg = read_config(Path(f"generators/{fixture}.yaml"), return_model="uniform")
    assert cfg.run_id == run_id
    root = generate(cfg, tmp_path)
    manifest = verify_local(root)
    assert fingerprint(root / "stream_manifest.json")["sha256"] == digest
    assert select_files(manifest, run_id, cfg.start_date.isoformat(), "walmart")


def test_ml_replay_and_selection(tmp_path):
    cfg = read_config(ML, days=2, rows_per_file=7)
    assert read_config(ML).run_id == "a357ac39beb97a574d58"
    first = generate(cfg, tmp_path / "a")
    second = generate(cfg, tmp_path / "b")
    manifest = verify_local(first)
    assert manifest == verify_local(second)
    assert manifest["contract"] == "batch-v2-ml"
    for channel, summary in manifest["channels"].items():
        assert len(summary["daily_truth"]) == 2
        assert summary["unique_orders"] == 80
        for day in summary["daily_truth"]:
            entries = select_files(manifest, cfg.run_id, day, channel)
            assert sum(f["rows"] for f in entries) == 42
            for f in entries:
                assert (first / f["path"]).read_bytes() == (second / f["path"]).read_bytes()
    changed = cfg.model_dump(mode="json")
    changed["ml"]["target_return_rate"] = 0.25
    assert GeneratorConfig.model_validate(changed).run_id != cfg.run_id


@pytest.mark.parametrize("field", ["version", "mode", "checksum", "truth", "inventory", "id"])
def test_reject_tampering(tmp_path, field):
    cfg = read_config(ML, days=1)
    root = generate(cfg, tmp_path)
    m = verify_local(root)
    day = cfg.start_date.isoformat()
    channel = m["channels"]["walmart"]
    if field == "version":
        m["contract"] = "batch-v3"
    elif field == "mode":
        m["config"]["return_model"] = "uniform"
    elif field == "checksum":
        channel["files"][0]["sha256"] = "invalid"
    elif field == "truth":
        channel["daily_truth"][day]["returns"] += 1
    elif field == "inventory":
        channel["files"] = []
    else:
        m["run_id"] = "1" * 20
    (root / "stream_manifest.json").write_text(json.dumps(m))
    with pytest.raises(ValueError):
        verify_local(root)
    with pytest.raises(ValueError):
        select_files(m, cfg.run_id, day, "walmart")


def test_ml_validation():
    with pytest.raises(ValidationError):
        GeneratorConfig(return_model="correlated")
    with pytest.raises(ValidationError):
        read_config(ML, return_model="uniform")
    params = read_config(ML).model_dump()
    params["ml"]["return_delay"]["max_days"] = 15
    with pytest.raises(ValidationError):
        GeneratorConfig(**params)


@pytest.mark.parametrize("seed", [42, 43, 44])
def test_signal_delay_and_money(seed):
    cfg = read_config(ML, seed=seed, days=8)
    outcomes = {"electronics": [], "fashion": [], "home": []}
    for channel in cfg.channels:
        for day in range(cfg.days):
            for order in daily_orders(cfg, channel, day):
                (item,) = order["items"]
                net = Decimal(item["unit_price"]) * item["qty"] - Decimal(item["discount"])
                assert net == Decimal(order["total_amount"])
                outcomes[item["product"]["category"]].append(bool(order["returns"]))
                assert "defective" not in order and "frequent" not in order
                for returned in order["returns"]:
                    assert Decimal(returned["refund_amount"]) == net
                    delay = datetime.fromisoformat(returned["return_ts"]) - datetime.fromisoformat(
                        order["order_ts"]
                    )
                    assert 1 <= delay.days <= 14
    rates = {k: sum(v) / len(v) for k, v in outcomes.items()}
    assert rates["fashion"] > rates["electronics"]
    population = len(cfg.channels) * cfg.days * cfg.orders_per_day_per_channel
    assert 0.08 < sum(map(sum, outcomes.values())) / population < 0.19
