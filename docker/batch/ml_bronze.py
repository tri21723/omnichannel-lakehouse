"""Exercise the real DP1 job and replay each completed slice in a fresh local catalog."""

import json
import logging
import os
from argparse import Namespace
from pathlib import Path
from tempfile import TemporaryDirectory

import boto3

from spark.jobs.dp1_bronze.main import main as ingest
from spark.lib.bronze import snapshot
from spark.lib.bronze_input import identity, read_manifest, select_files, stage
from spark.lib.bronze_jdbc import stage_jdbc


def main() -> None:
    from pyspark.sql import SparkSession

    bucket = os.environ["S3_RAW_BUCKET"]
    client = boto3.client(
        "s3",
        endpoint_url=os.environ["S3_ENDPOINT"],
        aws_access_key_id=os.environ["SPARK_S3_ACCESS_KEY"],
        aws_secret_access_key=os.environ["SPARK_S3_SECRET_KEY"],
    )
    (entry,) = client.list_objects_v2(Bucket=bucket, Prefix="manifests/")["Contents"]
    run_id = entry["Key"].split("/")[1]
    manifest, _ = read_manifest(client, bucket, run_id)
    assert manifest["contract"] == "batch-v2-ml"
    scope = os.environ["ML_BRONZE_SCOPE"]
    if scope not in {"edges", "all"}:
        raise ValueError("Expected edges or all")
    limit = int(os.environ["BRONZE_STAGE_MAX_BYTES"])
    spark = (
        SparkSession.builder.master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", os.environ["SPARK_SHUFFLE_PARTITIONS"])
        .config("spark.sql.session.timeZone", "UTC")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.lh", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lh.type", "hadoop")
        .config("spark.sql.catalog.lh.warehouse", Path("/runtime/iceberg").as_uri())
        .getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("WARN")
        for channel, summary in manifest["channels"].items():
            days = sorted(summary["daily_truth"])
            for day, truth in summary["daily_truth"].items():
                suffix = "_export" if channel == "walmart" else ""
                table = f"lh.bronze.{channel}_orders{suffix}_raw"
                entries = select_files(manifest, run_id, day, channel)
                rows = sum(f["rows"] for f in entries)
                expected = {"jsonl": {table: rows}}
                if channel == "walmart":
                    expected["jdbc"] = {f"lh.bronze.walmart_{k}_raw": v for k, v in truth.items()}
                for source, counts in expected.items():
                    args = Namespace(
                        run_id=run_id,
                        run_date=day,
                        channel=channel,
                        source=source,
                        mode="incremental",
                        verify=False,
                    )
                    if scope == "edges" and day not in (days[0], days[-1]):
                        # Bound Spark commits while still validating every staging input.
                        with TemporaryDirectory() as tmp:
                            if source == "jdbc":
                                _, evidence = stage_jdbc(spark, args, Path(tmp), limit)
                                actual = {k: v["rows"] for k, v in evidence["tables"].items()}
                                assert actual == truth
                            else:
                                stage(client, bucket, entries, Path(tmp), limit)
                        continue
                    batch = identity(run_id, day, channel, source)
                    ledger = Path("/runtime/bronze") / f"{batch}.json"
                    ingest(args, spark)
                    before = ledger.read_bytes()
                    state = json.loads(before)
                    assert state["status"] == "completed"
                    assert {
                        t: int(e["content"]["rows"]) for t, e in state["tables"].items()
                    } == counts
                    ingest(args, spark)
                    assert ledger.read_bytes() == before
                    for t, e in state["tables"].items():
                        assert snapshot(spark, t) == e["snapshot"]
                    logging.info(json.dumps({"replayed": batch, "rows": counts}))
    finally:
        spark.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
