"""Match live DP4, Gold and DP3 pins. Only two DP3 tables are read."""

import json
import os
import re
import subprocess
import sys
from datetime import date, timedelta
from pathlib import Path

from spark.jobs.risk_inputs import DP3, GOLD, sha
from spark.lib.bronze import event, save_state
from spark.lib.dp3_publish import scopes_are_current
from spark.lib.fixture_contract import FEATURES, calendar, ledger
from spark.lib.return_risk import HORIZON, POLICY, RUN, check, digest
from spark.lib.silver_publish import frame_at, summary
from spark.lib.warehouse_input import compute_export_window
from spark.lib.warehouse_publish import (
    compute_export_id,
    load_warehouse_ledger,
    verify_warehouse_ledger,
)

FIELDS = {
    "fact_orders": GOLD["fact_orders"] + " order_id channel_key order_date_key status is_deleted",
    "fact_order_items": GOLD["fact_order_items"] + " order_ts",
    "dim_product": GOLD["dim_product"],
    "fact_returns": "order_key return_ts",
    "feat_customer_daily": DP3["feat_customer_daily"] + " customer_id as_of_date as_of_ts",
    "feat_product_daily": DP3["feat_product_daily"] + " product_id as_of_date as_of_ts",
}


def worker(action: str, folder: Path, *args: str) -> None:
    env = {
        k: os.environ[k]
        for k in (
            "PATH",
            "MLFLOW_TRACKING_URI",
            "RISK_REPORT_ROOT",
            "RISK_MODEL_NAME",
            "HOME",
            "RISK_CACHE",
            "RISK_MODEL_ALIAS",
        )
    }
    env.update(
        PYTHONPATH=os.environ["RISK_PYTHONPATH"],
        OMP_NUM_THREADS="1",
        OPENBLAS_NUM_THREADS="1",
        GIT_PYTHON_REFRESH="quiet",
        MLFLOW_ENABLE_ARTIFACTS_PROGRESS_BAR="false",
    )
    subprocess.run(
        [sys.executable, "-m", "ml.batch", action, str(folder), *args], env=env, check=True
    )


def source_pins(run: str, day: str, gold: dict, dp3: dict, db: dict) -> dict:
    start, end = compute_export_window(day)
    meta = db["runs"][run]
    gold_id = compute_export_id(gold)
    check(
        run in gold["runs"]
        and meta["gold_publication_id"] == gold_id
        and meta["run_date"] == day
        and meta["window_start"] == start.isoformat()
        and meta["window_end"] == end.isoformat(),
        "Stale or mismatched DP4 run, window or Gold publication",
    )
    dates = calendar(date.fromisoformat(day), (end - start).days + 1)
    check(
        scopes_are_current(dp3["runs"][run], FEATURES, dates, gold_id, HORIZON, "incremental"),
        "Missing or stale DP3 date provenance",
    )
    snapshots = {}
    for name in FIELDS:
        layer = dp3 if name in FEATURES else gold
        snapshot = layer["tables"]["lh.gold." + name]["snapshot"]
        check(isinstance(snapshot, int) and snapshot > 0, "Missing input snapshot")
        snapshots[name] = snapshot
    return dict(
        run=run,
        day=day,
        start=start.date().isoformat(),
        gold=gold_id,
        dp3=compute_export_id(dp3),
        dp4=digest(meta),
        snapshots=snapshots,
        orders=meta["tables"]["warehouse.fact_orders"]["rows"],
        policy=POLICY,
    )


def replay_sources(root: Path, args, meta: dict) -> dict:
    """Unrelated backfills may advance global heads. Never change a prepared attempt."""
    key = digest([args.run_id, args.run_date, args.model_version])
    attempt = root / "attempts" / key / "attempt.json"
    record = None
    if attempt.exists():
        record = json.loads(attempt.read_text())
    else:
        for path in (root / "ledger.json", root / "candidate" / "ledger.json"):
            if path.exists():
                current = json.loads(path.read_text())["runs"].get(args.run_id)
                if (
                    current
                    and current["pins"]["day"] == args.run_date
                    and current["pins"]["model"]["version"] == args.model_version
                ):
                    record = current
                    break
    if record is None:
        return {name: ledger(name) for name in ("gold", "dp3")}
    pins = record["pins"]
    check(
        digest(pins) == record["publication_id"]
        and pins["run"] == args.run_id
        and pins["day"] == args.run_date
        and pins["model"]["version"] == args.model_version
        and pins["dp4"] == digest(meta)
        and pins["gold"] == meta["gold_publication_id"]
        and all(re.fullmatch("[0-9a-f]{64}", pins[k]) for k in ("gold", "dp3")),
        "DP4 or scoring pins changed",
    )
    return {name: ledger(name, pins[name]) for name in ("gold", "dp3")}


def preflight(spark, args, root: Path):
    db, _ = load_warehouse_ledger(spark=spark)
    layers = replay_sources(root, args, db["runs"][args.run_id])
    pins = source_pins(args.run_id, args.run_date, **layers, db=db)
    verify_warehouse_ledger(spark, db, target_run_id=args.run_id)
    return pins, layers


def extract(spark, pins: dict, layers: dict, folder: Path) -> None:
    from pyspark.sql import functions as F

    start, end = compute_export_window(pins["day"])
    for name, fields in FIELDS.items():
        table = "lh.gold." + name
        layer = layers["dp3" if name in FEATURES else "gold"]
        entry = layer["tables"][table]
        frame = frame_at(spark, table, entry, spark.table(table).schema)
        check(summary(frame) == entry["content"], f"Snapshot mismatch for {name}")
        frame = frame.filter(F.col(RUN) == pins["run"])
        if name in FEATURES:
            frame = frame.filter(
                F.col("as_of_date").between(
                    (start - timedelta(days=1)).date(), date.fromisoformat(pins["day"])
                )
            )
            bad = ~F.col("_gold_publication_id").eqNullSafe(pins["gold"])
            from spark.lib.dp3_entities import POLICY as feature_policy

            check(
                not frame.filter(bad | ~F.col("_policy_version").eqNullSafe(feature_policy)).take(
                    1
                ),
                "DP3 row provenance mismatch",
            )
        elif name != "dim_product":
            col = F.col("return_ts" if name == "fact_returns" else "order_ts")
            frame = frame.filter((col >= F.lit(start)) & (col < F.lit(end)))
        frame = frame.select(RUN, "channel", *fields.split())
        with (folder / f"{name}.jsonl").open("w") as out:
            for line in frame.toJSON().toLocalIterator():
                out.write(line + "\n")
        event("dp5_input", table=name, snapshot=entry["snapshot"])


def materialize(spark, pins: dict, layers: dict, folder: Path) -> dict:
    if not (folder / "payload.json").exists():
        save_state(folder / "pins.json", pins)
        manifest = folder / "extracted.json"
        if not manifest.exists():
            extract(spark, pins, layers, folder)
            save_state(manifest, {name: sha(folder / f"{name}.jsonl") for name in FIELDS})
        check(
            json.loads(manifest.read_text())
            == {name: sha(folder / f"{name}.jsonl") for name in FIELDS},
            "Staged inputs changed",
        )
        worker("score", folder)
    return json.loads((folder / "payload.json").read_text())
