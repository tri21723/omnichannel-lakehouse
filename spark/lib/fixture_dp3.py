"""Pinned calendar benchmarks and feature/label publication for M1B."""

import time
from datetime import date, timedelta
from pathlib import Path

from spark.lib.bronze import event, save_state
from spark.lib.dp3_features import build_calendar_features, build_features
from spark.lib.dp3_input import DEFAULT_GOLD_ROOT, load_gold_publication, read_gold_entities
from spark.lib.dp3_labels import build_return_labels
from spark.lib.dp3_publish import publish_dp3, replace_dp3_table
from spark.lib.fixture_contract import HORIZON, LABEL_DAYS, ROOT, calendar

REPORT = ROOT / "benchmarks"


def compare_reference(spark, frames, run, pub, days, tables):
    reference = build_features(spark, frames, run, pub, days)
    for name, df in reference.items():
        actual = tables[name].filter(tables[name].as_of_date.cast("string").isin(days))
        if df.exceptAll(actual).take(1) or actual.exceptAll(df).take(1):
            raise ValueError("Calendar result differs from scalar DP3")
    event("fixture_parity", days=days)


def benchmark(spark, frames, run, pub, days):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lh.benchmark")
    started = time.monotonic()
    tables = build_calendar_features(spark, frames, run, pub, days)
    plan = {
        name: len(df._jdf.queryExecution().optimizedPlan().numberedTreeString().splitlines())
        for name, df in tables.items()
    }
    materialized = {k: v.localCheckpoint(eager=True) for k, v in tables.items()}
    compute = time.monotonic() - started
    results = {}
    for name, df in materialized.items():
        table = f"lh.benchmark.m1b_{run}_{name}_{len(days)}"
        results[name] = replace_dp3_table(spark, table, df)
    report = dict(
        run_id=run,
        gold_publication_id=pub,
        days=len(days),
        nodes=plan,
        compute_seconds=round(compute, 3),
        elapsed_seconds=round(time.monotonic() - started, 3),
        driver_peak_bytes=int(Path("/sys/fs/cgroup/memory.peak").read_text()),
        tables=results,
    )
    if len(days) == 7:
        compare_reference(spark, frames, run, pub, days, materialized)
    REPORT.mkdir(exist_ok=True, parents=True)
    save_state(REPORT / f"{run}-{len(days)}.json", report)
    event("fixture_benchmark", **report)


def run_dp3(spark, args, ml):
    ledger, pub = load_gold_publication(DEFAULT_GOLD_ROOT / "ledger.json")
    frames, _, _ = read_gold_entities(spark, ledger, args.run_id, publication_id=pub)
    end = date.fromisoformat(args.run_date)
    days = calendar(end, 120 if ml else 3)
    if args.step == "benchmark":
        benchmark(spark, frames, args.run_id, pub, days[: args.size])
        return
    labels = (
        [days[n - 1] for n in LABEL_DAYS] if ml else days + [(end + timedelta(days=15)).isoformat()]
    )
    if args.step == "features":
        tables = build_calendar_features(spark, frames, args.run_id, pub, days)
    else:
        days = labels
        tables = build_return_labels(spark, frames, args.run_id, pub, days, horizon_days=HORIZON)
    ready = {name: df.localCheckpoint(eager=True) for name, df in tables.items()}
    _, skipped = publish_dp3(
        spark, ready, args.run_id, pub, mode=args.mode, as_of_dates=days, horizon_days=HORIZON
    )
    event("fixture_dp3", run_id=args.run_id, stage=args.step, skipped=skipped)
