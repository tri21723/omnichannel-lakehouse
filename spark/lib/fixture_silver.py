"""Normalize multiple immutable fixture slices in a single Silver publication."""

import hashlib
import json

from spark.jobs.dp2_silver.main import ROOT, key_settings
from spark.lib.bronze import event
from spark.lib.fixture_bronze import read_groups
from spark.lib.silver_expand import expand
from spark.lib.silver_pipeline import candidates
from spark.lib.silver_publish import publish


def expanded_inputs(spark, pins):
    from pyspark.sql import functions as F

    frames = []
    for name, df in read_groups(spark, pins):
        frames.append(df.withColumn("_table", F.lit(name)))
    source = frames[0]
    for other in frames[1:]:
        source = source.unionByName(other)

    def unpack(row):
        pin_id, state = pins[row["_batch_id"]]
        table = row["_table"]
        channel = row["_channel"]
        raw = row["_raw"]
        if row["_source_type"] == "jsonl":
            records = expand(raw, channel)
        else:
            records = [
                dict(
                    entity=row["_source_table"].split(".")[-1],
                    _raw=raw,
                    _parent_order_id=json.loads(raw).get("order_id"),
                    _source_ordinal="jdbc",
                    _source_record_hash=hashlib.sha256(raw.encode()).hexdigest(),
                )
            ]
        for record in records:
            yield dict(
                **record,
                _table=table,
                _channel=channel,
                _run_date=row["_run_date"],
                _dataset_run_id=row["_dataset_run_id"],
                _batch_id=row["_batch_id"],
                _pin=pin_id,
                _snapshot=state["tables"][table]["snapshot"],
            )

    return spark.createDataFrame(
        source.rdd.flatMap(unpack),
        "entity string,_raw string,_parent_order_id string,_source_ordinal string,"
        "_source_record_hash string,_table string,_channel string,_run_date date,"
        "_dataset_run_id string,_batch_id string,_pin string,_snapshot long",
    ).cache()


def publish_fixtures(spark, pins):
    key, version = key_settings()
    prior = ROOT / "ledger.json"
    slices = json.loads(prior.read_text())["slices"] if prior.exists() else {}
    new = {b: item for b, item in pins.items() if b not in slices}
    if any(slices[b]["input_id"] != p for b, (p, _) in pins.items() if b in slices):
        raise ValueError("Fixture source drift requires explicit correction")
    pin_id, state = next(iter((new or pins).values()))
    result = {}
    if new:
        data = expanded_inputs(spark, new)
        result = candidates(spark, {}, state, None, key, version, grouped=data)
    ledger, skipped = publish(
        spark,
        result,
        pin_id,
        state,
        version,
        ROOT,
        key_id=hashlib.sha256(key).hexdigest(),
        pins=new or pins,
    )
    for batch in pins:
        if any(v["rejected"] for v in ledger["accounting"][batch].values()):
            raise ValueError(f"Inspect Silver quarantine for batch {batch}")
    event("fixture_silver", slices=len(pins), skipped=skipped)
    return ledger
