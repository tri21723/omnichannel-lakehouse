"""Isolated DP5 worker. No access to labels, JDBC credentials or Spark packages required."""

import json
import os
import shutil
import sys
from pathlib import Path

from ml.common import save, sha
from spark.lib.return_risk import (
    CUSTOMER,
    FEATURES,
    HORIZON,
    POLICY,
    PRED,
    PRODUCT,
    PUB,
    RUN,
    check,
    digest,
    exposure,
    normalize,
    operational,
    prediction_key,
)


def resolve(folder: Path, version: str, alias: str) -> None:
    from mlflow import MlflowClient

    from ml.features import CONTRACT
    from ml.report import cached

    name = os.environ["RISK_MODEL_NAME"]
    client = MlflowClient()
    entry = (
        client.get_model_version_by_alias(name, alias)
        if alias
        else client.get_model_version(name, version)
    )
    check(str(entry.version) == version, "Alias does not match approved candidate")
    cache = cached(version)
    report = cache["report"]
    decision = cache["decision"]
    check(
        report["name"] == name
        and entry.run_id == report["run_id"]
        and report["verified"]
        and report["experiment"] == entry.tags["experiment"] == "E5"
        and decision["contract"] == CONTRACT,
        "Unverified candidate",
    )
    bundle = folder / "bundle.json"
    source = Path(client.download_artifacts(entry.run_id, "bundle.json", str(folder)))
    if source != bundle:
        shutil.copyfile(source, bundle)
    check(sha(bundle) == decision["sha256"] == entry.tags["sha256"], "Artifact mismatch")
    model = json.loads(bundle.read_text())
    check(model["contract"] == CONTRACT, "Model feature schema mismatch")
    train = decision["manifest"]["source"]
    save(
        folder / "model.json",
        dict(
            name=name,
            version=version,
            run_id=entry.run_id,
            sha256=sha(bundle),
            feature=CONTRACT["version"],
            decision=model["decision"],
            report=f"versions/{version}/report.json",
            report_hash=digest(report),
            training=dict(
                gold=train["identity"]["gold"],
                dp3=train["identity"]["dp3"],
                dataset=train["identity"]["run_id"],
                snapshots={k: v["snapshot"] for k, v in train["tables"].items()},
            ),
        ),
    )


def latest(df, entity, pins):
    import pandas as pd

    id_col = entity + "_id"
    day = df.loc[df.as_of_date == pins["day"]]
    records = []
    for raw in day.to_dict("records"):
        vector = {
            k: None if pd.isna(v) else v
            for k, v in raw.items()
            if k not in {"as_of_date", "as_of_ts", RUN, "channel", id_col, entity + "_key"}
        }
        records.append(
            {
                RUN: pins["run"],
                PUB: digest(pins),
                "as_of_date": pins["day"],
                "channel": raw["channel"],
                id_col: raw[id_col],
                "features": vector,
                "_feature_hash": digest(vector),
                "_feature_policy_version": pins["model"]["feature"],
            }
        )
    return records


def score(folder: Path) -> None:
    import pandas as pd

    from ml.dataset import KEY, ORDER, join_history, utc
    from ml.features import vectorize
    from ml.inference import Predictor

    pins = json.loads((folder / "pins.json").read_text())
    model = pins["model"]
    check(sha(folder / "bundle.json") == model["sha256"], "Cached artifact changed")
    predictor = Predictor.load(folder / "bundle.json")
    cutoff = pd.Timestamp(pins["day"], tz="UTC") + pd.Timedelta(days=1)

    def read(table):
        with (folder / f"{table}.jsonl").open() as stream:
            return pd.DataFrame.from_records(json.loads(line) for line in stream)

    rows = read("fact_orders")
    rows["order_ts"] = utc(rows.order_ts)
    rows["as_of_date"] = (rows.order_ts - pd.Timedelta(days=1)).dt.strftime("%Y-%m-%d")
    items = read("fact_order_items")
    items["order_ts"] = utc(items.order_ts)
    rows = rows.merge(items, on=ORDER + ["order_ts"], how="left", validate="one_to_one")
    rows = rows.merge(
        read("dim_product"), on=KEY + ["product_key"], how="left", validate="many_to_one"
    )
    check(rows.category.notna().all() and len(rows) == pins["orders"], "Missing order dimension")
    payload = {}
    for entity, table in (("customer", CUSTOMER), ("product", PRODUCT)):
        history = read(f"feat_{entity}_daily")
        history["as_of_ts"] = utc(history.as_of_ts)
        check(
            (history.as_of_ts == utc(history.as_of_date) + pd.Timedelta(days=1)).all(),
            "Wrong DP3 cutoff",
        )
        payload[table] = latest(history, entity, pins)
        check(
            set(history.loc[history.as_of_date == pins["day"], "channel"]) == set(rows.channel),
            "Missing simulator partition",
        )
        rows = join_history(rows, history, entity)
    returns = read("fact_returns")
    observed = {} if returns.empty else returns.groupby("order_key").return_ts.min().to_dict()
    matrix = vectorize(rows, predictor.bundle["medians"])
    explanations = predictor.explain(matrix)
    predictions = []
    features = []
    for order, vector, why in zip(
        rows.to_dict("records"), matrix.to_dict("records"), explanations, strict=True
    ):
        mature, state = operational(order, cutoff, observed.get(order["order_key"]))
        score, value = exposure(why["probability"], order["net_amount"])
        reasons = [r["code"] for r in why["reasons"]] + [None] * 3
        pred = {
            k: order[k]
            for k in (
                *KEY,
                "order_key",
                "order_id",
                "channel_key",
                "customer_key",
                "order_ts",
                "order_date_key",
                "currency",
                "net_amount",
            )
        }
        pred.update(
            _scoring_publication_id=digest(pins),
            scoring_as_of_date=pins["day"],
            feature_as_of_date=order["as_of_date"],
            horizon_days=HORIZON,
            is_mature=mature,
            operational_state=state,
            risk_score=score,
            risk_tier=why["tier"],
            expected_refund_amount=value,
            top_reason_1=reasons[0],
            top_reason_2=reasons[1],
            top_reason_3=reasons[2],
            recommended_action=why["action"],
            _model_name=model["name"],
            _model_version=model["version"],
            _mlflow_run_id=model["run_id"],
            _gold_publication_id=pins["gold"],
            _dp3_publication_id=pins["dp3"],
            _feature_policy_version=model["feature"],
            _decision_policy_version=model["decision"],
            _feature_hash=digest(vector),
            _policy_version=POLICY,
        )
        pred = normalize(pred)
        pred["prediction_key"] = prediction_key(pred)
        pred["_record_hash"] = digest(pred)
        predictions.append(pred)
        features.append(
            dict(
                prediction_key=pred["prediction_key"],
                features=vector,
                contributions=dict(reasons=why["reasons"], probability=str(why["probability"])),
            )
        )
    payload[PRED] = predictions
    payload[FEATURES] = features
    save(folder / "payload.json", payload)


if __name__ == "__main__":
    action, folder, *args = sys.argv[1:]
    if action in ("add_probe", "remove_probe"):
        from mlflow import MlflowClient

        version, alias = args
        client = MlflowClient()
        name = os.environ["RISK_MODEL_NAME"]
        check(alias.startswith("dp5_probe_"), "Invalid test alias")
        if action == "add_probe":
            check(alias not in client.get_registered_model(name).aliases, "Probe already exists")
            client.set_registered_model_alias(name, alias, version)
        else:
            check(
                str(client.get_model_version_by_alias(name, alias).version) == version,
                "Alias changed concurrently",
            )
            client.delete_registered_model_alias(name, alias)
            check(alias not in client.get_registered_model(name).aliases, "Alias did not change")
    elif action in ("promote", "release_check"):
        from ml.promote import promote

        promote(Path(folder), action == "promote")
    elif action == "resolve":
        resolve(Path(folder), *args)
    elif action == "score":
        score(Path(folder))
    else:
        raise ValueError("Unknown DP5 operation")
