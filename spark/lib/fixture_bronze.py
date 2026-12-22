"""Bounded fixture backfill. One merge per table, one normal completion per UTC day."""

import json
import os
import tempfile
from argparse import Namespace
from collections import defaultdict
from datetime import date, timedelta
from pathlib import Path

import boto3
from botocore.config import Config

from spark.lib.bronze import (
    AUDIT_SCHEMA,
    event,
    grouped_content,
    input_digest,
    replace_slice,
    save_state,
    writer_lock,
)
from spark.lib.bronze_input import identity, read_manifest, select_files, stage
from spark.lib.bronze_jdbc import stage_jdbc
from spark.lib.silver_input import load_pin, pin_completion

ROOT = Path("/runtime/bronze")
INPUTS = Path("/runtime/silver/inputs")


def summaries(frame, selections=None) -> dict:
    # Carry audit keys into the aggregate so a correct payload on a wrong day cannot pass.
    counts = {}
    for row in grouped_content(
        frame, "_batch_id", "_dataset_run_id", "_channel", "_run_date", "_source_type"
    ).collect():
        batch = row["_batch_id"]
        selection = dict(
            run_id=row["_dataset_run_id"],
            channel=row["_channel"],
            run_date=str(row["_run_date"]),
            source=row["_source_type"],
        )
        if batch in counts or (selections is not None and selections.get(batch) != selection):
            raise ValueError("Unexpected Bronze audit identity")
        counts[batch] = {k: str(row[k] or 0) for k in ("rows", "h1", "h16")}
    return counts


def ingest_group(spark, client, manifest, digest, channel, source, days):
    from pyspark.sql import functions as F

    bucket = os.environ["S3_RAW_BUCKET"]
    limit = int(os.environ["BRONZE_STAGE_MAX_BYTES"])
    run = manifest["run_id"]
    states, missing = {}, {}
    for day in days:
        batch = identity(run, day, channel, source)
        selection = dict(run_id=run, run_date=day, channel=channel, source=source)
        path = ROOT / f"{batch}.json"
        if path.exists():
            state = json.loads(path.read_text())
            if state.get("status") == "completed":
                if state["manifest_hash"] != digest or state["selection"] != selection:
                    raise ValueError("Existing Bronze source differs")
                states[batch] = state
                continue
        missing[batch] = selection
    staging = Path(os.environ["BRONZE_STAGE_DIR"])
    staging.mkdir(exist_ok=True, parents=True)
    with tempfile.TemporaryDirectory(dir=staging) as tmp:
        files = {}
        for batch, selection in missing.items():
            args = Namespace(**selection)
            day = args.run_date
            folder = Path(tmp) / batch
            folder.mkdir()
            entries = select_files(manifest, run, day, channel)
            evidence = {}
            if source == "jdbc":
                parts, evidence = stage_jdbc(spark, args, folder, limit)
                truth = manifest["channels"][channel].get("daily_truth", {}).get(day)
                if truth and {n: v["rows"] for n, v in evidence["tables"].items()} != truth:
                    raise ValueError("JDBC daily truth mismatch")
                by_table = {f"walmart_{name}_raw": [file] for name, file in parts.items()}
            else:
                suffix = "_export" if channel == "walmart" else ""
                by_table = {
                    f"{channel}_orders{suffix}_raw": stage(client, bucket, entries, folder, limit)
                }
            for name, paths in by_table.items():
                target = files.setdefault(name, Path(tmp) / f"{name}.jsonl")
                with target.open("a") as out:
                    for path in paths:
                        with path.open() as stream:
                            for line in stream:
                                record = json.loads(line)
                                record.update(
                                    _batch_id=batch,
                                    _channel=channel,
                                    _run_date=day,
                                    _source_type=source,
                                    _dataset_run_id=run,
                                )
                                out.write(json.dumps(record) + "\n")
            if sum(p.stat().st_size for p in files.values()) > limit:
                raise ValueError("Fixture staging limit exceeded")
            states[batch] = dict(
                status="completed",
                contract="bronze-v1",
                batch_id=batch,
                selection=selection,
                manifest_hash=digest,
                input_hash=input_digest(digest, args),
                tables={},
                source_evidence=evidence,
            )
        for name, path in files.items():
            table = "lh.bronze." + name
            df = (
                spark.read.schema(AUDIT_SCHEMA)
                .json(str(path))
                .withColumn("_ingest_ts", F.current_timestamp())
                .cache()
            )
            counts = summaries(df, missing)
            result = replace_slice(
                spark, table, df, args, dates=[s["run_date"] for s in missing.values()]
            )
            for batch in missing:
                content = counts.get(batch, dict(rows="0", h1="0", h16="0"))
                states[batch]["tables"][table] = {**result, "content": content}
            df.unpersist()
        for batch in missing:
            save_state(ROOT / f"{batch}.json", states[batch])
    event("fixture_bronze", run_id=run, channel=channel, source=source, written=len(missing))
    return states


def ingest(spark, run):
    client = boto3.client(
        "s3",
        endpoint_url=os.environ["S3_ENDPOINT"],
        aws_access_key_id=os.environ["SPARK_S3_ACCESS_KEY"],
        aws_secret_access_key=os.environ["SPARK_S3_SECRET_KEY"],
        region_name=os.environ["AWS_DEFAULT_REGION"],
        config=Config(s3={"addressing_style": "path"}),
    )
    manifest, digest = read_manifest(client, os.environ["S3_RAW_BUCKET"], run)
    cfg = manifest["config"]
    days = [
        (date.fromisoformat(cfg["start_date"]) + timedelta(days=n)).isoformat()
        for n in range(cfg["days"])
    ]
    pins = {}
    with writer_lock(ROOT):
        for channel in cfg["channels"]:
            source = "jdbc" if channel == "walmart" else "jsonl"
            states = ingest_group(spark, client, manifest, digest, channel, source, days)
            for batch, state in states.items():
                pin = pin_completion(ROOT / f"{batch}.json", state["selection"], INPUTS)
                pins[batch] = (pin.stem, load_pin(pin))
    return pins, days


def read_groups(spark, pins, *, check_current=False):
    """Read each exact snapshot once. Reconcile every batch before normalization."""
    from pyspark.sql import functions as F

    from spark.lib.silver_publish import frame_at

    groups = defaultdict(dict)
    selections = {b: s["selection"] for b, (_, s) in pins.items()}
    for batch, (_, state) in pins.items():
        for table, e in state["tables"].items():
            groups[table, e["snapshot"]][batch] = e
    for (table, _), expected in groups.items():
        df = frame_at(spark, table, next(iter(expected.values())), AUDIT_SCHEMA)
        df = df.filter(F.col("_batch_id").isin(list(expected)))
        actual = summaries(df, selections)
        for batch, e in expected.items():
            if actual.get(batch, dict(rows="0", h1="0", h16="0")) != e["content"]:
                raise ValueError("Pinned Bronze fixture content mismatch")
        yield table, df
    if check_current:
        for table in {name for name, _ in groups}:
            current = spark.table(table).filter(
                F.col("_dataset_run_id").isin(sorted({s["run_id"] for s in selections.values()}))
            )
            expected = {
                b: e["content"]
                for (name, _), group in groups.items()
                if name == table
                for b, e in group.items()
                if int(e["content"]["rows"])
            }
            if summaries(current, selections) != expected:
                raise ValueError(f"Bronze head differs from pinned evidence for {table}")
