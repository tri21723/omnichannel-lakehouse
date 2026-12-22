"""Reconcile dated DP3 rows, legacy scopes and the committed PostgreSQL export."""

import json

from spark.lib.bronze import event, save_state
from spark.lib.fixture_bronze import INPUTS, read_groups
from spark.lib.fixture_contract import (
    BASE,
    DAYS,
    FEATURES,
    HORIZON,
    LABEL,
    LABEL_DAYS,
    LABELS,
    LAYERS,
    ML,
    ROOT,
    check_dates,
    check_export,
    digest,
    ledger,
)
from spark.lib.silver_input import load_pin, validate_completion
from spark.lib.silver_publish import frame_at, record_digest, summary
from spark.lib.warehouse_publish import load_warehouse_ledger, verify_warehouse_ledger


def scope_evidence(frame) -> dict:
    from pyspark.sql import functions as F

    columns = ["_dataset_run_id"]
    if "currency" in frame.columns:
        columns.append("currency")
    amounts = [
        F.sum(c).alias(c)
        for c in ("net_amount", "net_line_amount", "total_amount", "refund_amount")
        if "currency" in frame.columns and c in frame.columns
    ]
    fingerprint = record_digest(frame)
    hashes = [
        F.sum(F.conv(F.substring(fingerprint, i, 15), 16, 10).cast("decimal(38,0)"))
        for i in (1, 16)
    ]
    rows = (
        frame.filter(F.col("_dataset_run_id").isin(list(BASE)))
        .groupBy(*columns)
        .agg(F.count("*"), *hashes, *amounts)
        .collect()
    )
    return {tuple(row[: len(columns)]): tuple(row[len(columns) :]) for row in rows}


def verify_archives(spark, prior: dict, current: dict) -> dict:
    frames = {}
    for layer in LAYERS:
        old = ledger(layer, prior[layer])
        new = current[layer]
        index = "slices" if layer == "silver" else "runs"
        for key, value in old[index].items():
            if new[index].get(key) != value:
                raise ValueError(f"Changed {layer} metadata for {key}")
        if layer == "warehouse":
            continue
        for table, evidence in old["tables"].items():
            schema = spark.table(table).schema
            before = frame_at(spark, table, evidence, schema)
            latest = new["tables"][table]
            after = frame_at(spark, table, latest, schema)
            if summary(before) != evidence["content"] or summary(after) != latest["content"]:
                raise ValueError(f"Content mismatch for {table}")
            if scope_evidence(before) != scope_evidence(after):
                raise ValueError(f"Changed historical data for {table}")
            frames[table] = after
        event("fixture_archives_verified", layer=layer, tables=len(old["tables"]))
    return frames


def verify_coverage(frames: dict, pub: str) -> dict:
    from pyspark.sql import functions as F

    def ml(name):
        return frames["lh.gold." + name].filter(F.col("_dataset_run_id") == ML)

    def daily(name, key):
        frame = ml(name)
        valid = (F.col("_gold_publication_id") == pub) & (
            F.col("as_of_ts") == F.date_add("as_of_date", 1).cast("timestamp")
        )
        if name == LABEL:
            mature = F.expr(f"order_ts + INTERVAL {HORIZON} DAYS < as_of_ts")
            valid = (
                valid
                & (F.col("horizon_days") == HORIZON)
                & (F.col("order_ts") < F.col("as_of_ts"))
                & (F.col("is_mature") == mature)
                & (F.col("is_returned").isNotNull() == mature)
            )
        if frame.filter(~F.coalesce(valid, F.lit(False))).take(1):
            raise ValueError(f"Bad cutoff, maturity or pin for {name}")
        mature_rows = F.count("is_returned") if name == LABEL else F.count("*")
        return {
            str(r[0]): tuple(r[1:])
            for r in frame.groupBy("as_of_date")
            .agg(F.count("*"), F.countDistinct(key), mature_rows)
            .collect()
        }

    for name, entity, fact in zip(
        FEATURES, ("customer", "product"), ("fact_orders", "fact_order_items"), strict=True
    ):
        key = entity + "_key"
        n = ml("dim_" + entity).count()
        if daily(name, key) != {d: (n, n, n) for d in DAYS}:
            raise ValueError(f"Incomplete feature calendar for {name}")
        required = (
            ml(fact)
            .filter(F.to_date("order_ts") >= F.lit(DAYS[30]).cast("date"))
            .select(key, F.date_sub("order_ts", 1).alias("as_of_date"))
        )
        if required.join(ml(name), [key, "as_of_date"], "left_anti").take(1):
            raise ValueError(f"Missing D-1 feature for {entity}")
    labels = daily(LABEL, "order_key")
    expected = {
        d: (200 * n, 200 * n, 200 * (n - HORIZON)) for d, n in zip(LABELS, LABEL_DAYS, strict=True)
    }
    if labels != expected:
        raise ValueError(f"Unexpected label counts {labels}")
    return labels


def verify_fixture(spark) -> None:
    current = {k: ledger(k) for k in LAYERS}
    pins = {k: digest(v) for k, v in current.items()}
    prior = json.loads((ROOT / "baseline.json").read_text())
    if current["gold"]["runs"][ML]["silver_publication_id"] != pins["silver"]:
        raise ValueError("Gold does not reference the frozen Silver publication")
    check_dates(current["dp3"]["runs"][ML], pins["gold"])
    check_export(current["warehouse"]["runs"][ML], pins["gold"])
    db, _ = load_warehouse_ledger(spark=spark)
    if db != current["warehouse"]:
        raise ValueError("Warehouse export mirror differs from PostgreSQL")
    verify_warehouse_ledger(spark, db)
    inputs = {}
    for batch, s in current["silver"]["slices"].items():
        if s["selection"]["run_id"] in (*BASE, ML):
            pid = s["input_id"]
            state = load_pin(INPUTS / f"{pid}.json")
            path = ROOT.parent / "bronze" / f"{batch}.json"
            if state != validate_completion(json.loads(path.read_text()), s["selection"]):
                raise ValueError("Bronze completion differs from published input")
            inputs[batch] = (pid, state)
    if len(inputs) != 645:
        raise ValueError("Expected 645 Bronze daily inputs")
    for _ in read_groups(spark, inputs, check_current=True):
        pass
    frames = verify_archives(spark, prior, current)
    counts = {}
    for table in ("lh.silver.orders", "lh.gold.fact_orders"):
        counts = {r[0]: r[1] for r in frames[table].groupBy("_dataset_run_id").count().collect()}
        for run, n in {**BASE, ML: 24000}.items():
            if counts.get(run) != n:
                raise ValueError(f"Incorrect order count for {table} {run}")
    labels = verify_coverage(frames, pins["gold"])
    path = ROOT / "verified.json"
    if path.exists() and json.loads(path.read_text()) != pins:
        raise ValueError("Publication changed since the last verified replay")
    if not path.exists():
        save_state(path, pins)
    event("fixture_verified", pins=pins, orders=counts, labels=labels)
