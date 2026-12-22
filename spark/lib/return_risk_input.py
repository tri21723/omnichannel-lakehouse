"""Match live DP4, Gold and DP3 pins. Only two DP3 tables are read."""

import json
import os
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


def preflight(spark, args):
    db, _ = load_warehouse_ledger(spark=spark)
    layers = {"gold": ledger("gold"), "dp3": ledger("dp3")}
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
