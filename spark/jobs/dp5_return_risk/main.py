"""DP5 publishes candidates by default. Active publication requires M4 evidence."""

import argparse
import logging
import os
import re
import uuid
from pathlib import Path

from spark.lib.bronze import event, snapshot
from spark.lib.return_risk import check
from spark.lib.return_risk_input import preflight, worker
from spark.lib.return_risk_publish import BOUNDARIES, TABLE, InterruptedPublication, migrate, run
from spark.lib.risk_release import ACTIVE, stage
from spark.lib.session import get_spark
from spark.lib.warehouse_input import parse_run_date


def recovery(spark, args, inputs, layers, root):
    # Use a disposable alias. Its removal makes any second resolution fail.
    args.model_alias = "dp5_probe_" + uuid.uuid4().hex
    worker("add_probe", root, args.model_version, args.model_alias)
    try:
        for stage in BOUNDARIES:
            try:
                result = run(spark, args, inputs, layers, root, fail_after=stage)
            except InterruptedPublication as error:
                check(str(error) == stage, "Unexpected failpoint")
                event("dp5_fault", stage=stage)
            else:
                event("dp5_already_committed", stage=stage, publication_id=result["publication_id"])
                break
            finally:
                if stage == "prepared":
                    worker("remove_probe", root, args.model_version, args.model_alias)
    finally:
        args.model_alias = "candidate"
    first = run(spark, args, inputs, layers, root)
    head = snapshot(spark, TABLE)
    again = run(spark, args, inputs, layers, root)
    check(first == again and head == snapshot(spark, TABLE), "Replay changed publication")
    event("dp5_replay_verified", snapshot=head)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--run-date", required=True)
    parser.add_argument("--mode", choices=["incremental", "full"], required=True)
    parser.add_argument("--model-version", required=True)
    parser.add_argument("--model-alias", default="candidate")
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--preflight", action="store_true")
    group.add_argument("--verify", action="store_true")
    group.add_argument("--test-recovery", action="store_true")
    group.add_argument("--fail-after", choices=BOUNDARIES)
    args = parser.parse_args()
    parse_run_date(args.run_date)
    if not re.fullmatch("[0-9a-f]{20}", args.run_id) or not args.model_version.isdecimal():
        parser.error("Invalid run or version")
    root = Path(os.environ["RISK_SCORING_ROOT"])
    if not ACTIVE:
        root = root / "candidate"
    root.mkdir(parents=True, exist_ok=True)
    spark = get_spark(app_name="dp5_return_risk")
    try:
        inputs, layers = preflight(spark, args, root)
        if ACTIVE:
            source = stage(root, args, inputs)
        migrate(spark, args.verify)
        if args.test_recovery:
            recovery(spark, args, inputs, layers, root)
        else:
            record = run(spark, args, inputs, layers, root, fail_after=args.fail_after)
            if ACTIVE and not args.verify:
                worker("promote", source)
                event(
                    "dp5_champion", publication=record["publication_id"], version=args.model_version
                )
    finally:
        spark.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    main()
