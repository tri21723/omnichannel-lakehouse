"""Content-addressed candidate MERGE and database-authoritative publication recovery."""

import json
import shutil
import tempfile
from datetime import date
from decimal import Decimal
from pathlib import Path

from spark.lib.bronze import event, save_state, snapshot
from spark.lib.return_risk import (
    PRED,
    PUB,
    RUN,
    check,
    digest,
    evidence,
    normalize,
    reconcile,
    validate_prediction,
)
from spark.lib.return_risk_input import materialize, worker
from spark.lib.return_risk_jdbc import dp4_pin, migration, publish, state, transaction
from spark.lib.risk_release import ACTIVE, PREFIX
from spark.lib.warehouse_input import normalize_utc_timestamp

TABLE = "lh.gold." + PREFIX + PRED
DDL = Path(__file__).resolve().parents[2] / "sql" / "iceberg" / "return_risk_contract.sql"
BOUNDARIES = (
    "prepared",
    "iceberg_committed",
    "before_warehouse_commit",
    "warehouse_committed",
    "verified",
)


class InterruptedPublication(RuntimeError):
    pass


def migrate(spark, verify=False):
    ddl = DDL.read_text().replace("lh.gold." + PRED, TABLE)
    if not verify:
        spark.sql(ddl)
    schema = spark.table(TABLE).schema
    expected = ddl.split(TABLE + " (")[1].split("\n)")[0].strip()
    declared = spark.createDataFrame([], expected).schema
    check(
        [(f.name, f.dataType) for f in schema] == [(f.name, f.dataType) for f in declared],
        "Iceberg prediction schema differs from DDL",
    )
    check(
        "PARTITIONED BY (scoring_as_of_date)" in spark.sql(f"SHOW CREATE TABLE {TABLE}").first()[0],
        "Wrong prediction partition",
    )
    with transaction(spark, readonly=verify) as conn:
        migration(conn, verify=verify)


def typed(row):
    row = row.copy()
    for k in ("feature_as_of_date", "scoring_as_of_date"):
        row[k] = date.fromisoformat(row[k])
    for k in ("risk_score", "expected_refund_amount", "net_amount"):
        row[k] = Decimal(row[k])
    row["order_ts"] = normalize_utc_timestamp(row["order_ts"])
    return row


def scope(spark, pins, at=None):
    from pyspark.sql import functions as F

    df = (
        spark.table(TABLE)
        if at is None
        else spark.read.format("iceberg").option("snapshot-id", str(at)).load(TABLE)
    )
    model = pins["model"]
    filtered = df.filter(
        (F.col(RUN) == pins["run"])
        & (F.col("scoring_as_of_date") == F.lit(pins["day"]).cast("date"))
        & (F.col("_model_name") == model["name"])
        & (F.col("_model_version") == model["version"])
        & (F.col("_feature_policy_version") == model["feature"])
    )
    return [normalize(r.asDict()) for r in filtered.collect()]


def check_rows(rows, pins, expected):
    for row in rows:
        validate_prediction(row, pins)
    check(evidence(rows) == expected, "Conflicting prediction scope; explicit revision required")


def commit_iceberg(spark, pins, payload, expected, fault):
    existing = scope(spark, pins)
    if not existing:
        df = spark.createDataFrame([typed(r) for r in payload[PRED]], spark.table(TABLE).schema)
        df.createOrReplaceTempView("dp5_predictions")
        spark.sql(
            f"""MERGE INTO {TABLE} t USING dp5_predictions s
            ON t.prediction_key=s.prediction_key
            WHEN NOT MATCHED THEN INSERT *"""
        )
        existing = scope(spark, pins)
    fault("iceberg_committed")
    check_rows(existing, pins, expected)
    return snapshot(spark, TABLE)


def mirror(root: Path, record: dict) -> None:
    archive = root / f"publication-{record['publication_id']}.json"
    path = root / "ledger.json"
    if archive.exists():
        check(json.loads(archive.read_text()) == record, "Conflicting scoring archive")
    else:
        save_state(archive, record)
    ledger = json.loads(path.read_text()) if path.exists() else dict(status="completed", runs={})
    run = record["pins"]["run"]
    if ledger["runs"].get(run) != record:
        ledger["runs"][run] = record
        save_state(path, ledger)


def run(spark, args, inputs, layers, root: Path, *, fail_after=None):
    def fault(stage):
        if stage == fail_after:
            raise InterruptedPublication(stage)

    key = digest([args.run_id, args.run_date, args.model_version])
    folder = root / "attempts" / key
    folder.mkdir(parents=True, exist_ok=True)
    attempt = folder / "attempt.json"
    saved = json.loads(attempt.read_text()) if attempt.exists() else None
    with transaction(spark, readonly=True) as conn:
        dp4_pin(conn, inputs)
        prior = state(conn, args.run_id)
    current = (
        prior
        and prior["scoring_as_of_date"] == args.run_date
        and (prior["_model_version"] == args.model_version)
    )
    if saved:
        pins = saved["pins"]
        check(
            {k: v for k, v in pins.items() if k != "model"} == inputs
            and digest(pins) == saved["publication_id"],
            "Conflicting attempt pins",
        )
        check(pins["model"]["version"] == args.model_version, "Version mismatch")
    elif current:
        pins = prior["ledger"]["pins"]
        check({k: v for k, v in pins.items() if k != "model"} == inputs, "Stale database pins")
    else:
        check(not args.verify, "Missing completed candidate")
        if not ACTIVE:
            worker("resolve", folder, args.model_version, args.model_alias)
        pins = dict(inputs, model=json.loads((folder / "model.json").read_text()))
        saved = dict(
            status="PREPARED",
            pins=pins,
            publication_id=digest(pins),
            previous=prior[PUB] if prior else None,
        )
        save_state(attempt, saved)
    if getattr(args, "preflight", False):
        import os

        from spark.jobs.risk_inputs import sha

        model = pins["model"]
        check(
            not ACTIVE
            and model["name"] == os.environ["RISK_MODEL_NAME"]
            and model["version"] == args.model_version
            and sha(folder / "bundle.json") == model["sha256"],
            "Model pin mismatch",
        )
        if current:
            check(prior[PUB] == digest(pins), "Stale warehouse model")
        event("dp5_preflight", publication_id=digest(pins))
        return pins
    if not current:
        fault("prepared")
    pid = digest(pins)
    if current:
        record = prior["ledger"]
        check(
            record["publication_id"] == pid
            and record["pins"] == pins
            and record["status"] == "completed",
            "Conflicting database ledger",
        )
        if saved and "snapshot" in saved:
            check(
                saved["snapshot"] == record["snapshot"] and saved["evidence"] == record["evidence"],
                "Attempt differs from database",
            )
    else:
        check(
            not args.verify
            and saved["status"] not in ("COMPLETED", "WAREHOUSE_COMMITTED", "VERIFIED")
            and (prior[PUB] if prior else None) == saved["previous"],
            "Refusing to overwrite a newer publication",
        )
        payload = materialize(spark, pins, layers, folder)
        proof = reconcile(payload, pins)
        check(saved.get("evidence", proof) == proof, "Staged rows changed")
        expected = proof["tables"][PRED]
        if "snapshot" in saved:
            snap = saved["snapshot"]
            check_rows(scope(spark, pins, snap), pins, expected)
            check_rows(scope(spark, pins), pins, expected)
            fault("iceberg_committed")
        else:
            snap = commit_iceberg(spark, pins, payload, expected, fault)
        check(snap is not None, "Missing Iceberg snapshot")
        saved.update(status="ICEBERG_COMMITTED", snapshot=snap, evidence=proof)
        save_state(attempt, saved)
        record = dict(
            status="completed", pins=pins, publication_id=pid, snapshot=snap, evidence=proof
        )
        publish(spark, record, payload, fault)
        saved["status"] = "WAREHOUSE_COMMITTED"
        save_state(attempt, saved)
    if current and args.mode == "full" and not args.verify:
        # Recompute independently without mutating the original attempt or consulting the alias.
        with tempfile.TemporaryDirectory(dir=root) as scratch:
            target = Path(scratch)
            shutil.copyfile(folder / "bundle.json", target / "bundle.json")
            rebuilt = materialize(spark, pins, layers, target)
            check(reconcile(rebuilt, pins) == record["evidence"], "Full replay drift")
    expected = record["evidence"]["tables"][PRED]
    check_rows(scope(spark, pins, record["snapshot"]), pins, expected)
    if snapshot(spark, TABLE) != record["snapshot"]:
        check_rows(scope(spark, pins), pins, expected)
    publish(spark, record, None, fault, verify_only=True)
    if saved and saved["status"] != "COMPLETED":
        saved["status"] = "VERIFIED"
        save_state(attempt, saved)
    fault("verified")
    mirror(root, record)
    if saved and saved["status"] != "COMPLETED":
        saved["status"] = "COMPLETED"
        save_state(attempt, saved)
    event(
        "dp5_verified",
        publication_id=pid,
        snapshot=record["snapshot"],
        replay=bool(current),
        **record["evidence"],
    )
    return record
