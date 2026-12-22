"""M1B fixture orchestration under the shared Spark driver lock."""

import argparse
import logging

from spark.lib.fixture_bronze import ingest
from spark.lib.fixture_contract import BASE, END, ML, SIZES
from spark.lib.session import get_spark


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--step", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--run-date", required=True)
    parser.add_argument("--mode", choices=["incremental"], required=True)
    parser.add_argument("--size", type=int, choices=SIZES)
    args = parser.parse_args()
    if args.run_id not in (*BASE, ML, "base"):
        parser.error("Expected a registered fixture run")
    if args.run_date != (END.isoformat() if args.run_id == ML else "2026-01-03"):
        parser.error("Expected frozen fixture end date")
    if args.step == "benchmark" and (args.run_id != ML or not args.size):
        parser.error("Benchmark requires ML run and size")
    args.publication_id = None
    spark = get_spark(app_name="ml-fixture")
    try:
        if args.step == "verify":
            from spark.lib.fixture_verify import verify_fixture

            verify_fixture(spark)
        elif args.step == "bronze":
            ingest(spark, args.run_id)
        elif args.step == "silver":
            from spark.lib.fixture_silver import publish_fixtures

            pins = {}
            for run in BASE if args.run_id == "base" else [args.run_id]:
                pins.update(ingest(spark, run)[0])
            publish_fixtures(spark, pins)
        elif args.step == "gold":
            from spark.jobs.dp2_silver.gold_main import run_job

            run_job(spark, args)
        elif args.step in ("features", "labels", "benchmark"):
            from spark.lib.fixture_dp3 import run_dp3

            run_dp3(spark, args, args.run_id == ML)
        elif args.step == "warehouse":
            from spark.jobs.dp4_warehouse.main import run_job

            run_job(spark, args)
        else:
            raise ValueError(args.step)
    finally:
        spark.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    main()
