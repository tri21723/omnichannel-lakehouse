"""Run sequential, isolated drivers under a single shared lock. Resume from committed archives."""

import argparse
import json
import logging
import os
import subprocess
from pathlib import Path

from spark.lib.bronze import event, save_state
from spark.lib.fixture_contract import (
    BASE,
    END,
    FEATURES,
    LABEL,
    LAYERS,
    ML,
    ROOT,
    digest,
    ledger,
)


def submit(step: str, run: str, size: int | None = None) -> None:
    end = END.isoformat() if run == ML else "2026-01-03"
    command = [
        str(Path(os.environ["SPARK_HOME"]) / "bin/spark-submit"),
        str(Path(__file__).with_name("ml_fixture.py")),
        "--mode",
        "incremental",
        "--step",
        step,
        "--run-id",
        run,
        "--run-date",
        end,
    ]
    if size:
        command.extend(["--size", str(size)])
    event("fixture_submit", step=step, run_id=run, size=size)
    subprocess.run(command, check=True)


def completed(layer: str, run: str) -> bool:
    return run in ledger(layer).get("runs", {})


def outputs(runs: list[str]) -> None:
    for run in runs:
        tables = ledger("dp3").get("runs", {}).get(run, {}).get("tables", [])
        for step, names in (("features", FEATURES), ("labels", [LABEL])):
            if not all(f"lh.gold.{name}" in tables for name in names):
                submit(step, run)
        if not completed("warehouse", run):
            submit("warehouse", run)


def prepare_gold() -> None:
    baseline = ROOT / "baseline.json"
    if not baseline.exists():
        if any(s["selection"]["run_id"] == ML for s in ledger("silver").get("slices", {}).values()):
            raise ValueError("Cannot reconstruct a pre-ML baseline from a mixed publication")
        if not all(completed("gold", run) for run in BASE):
            submit("silver", "base")
        for run in BASE:
            if not completed("gold", run):
                submit("gold", run)
        outputs(list(BASE))
        save_state(baseline, {k: digest(ledger(k)) for k in LAYERS})
    for layer, pin in json.loads(baseline.read_text()).items():
        ledger(layer, pin)
    if not completed("gold", ML):
        submit("silver", ML)
        submit("gold", ML)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gold-only", action="store_true")
    args = parser.parse_args()
    ROOT.mkdir(parents=True, exist_ok=True)
    prepare_gold()
    if args.gold_only:
        return
    outputs([ML])
    submit("verify", ML)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    main()
