"""Point-in-time joins over the six immutable M1B projections."""

import hashlib
import json
import os
from pathlib import Path

import pandas as pd

from ml.common import PROTOCOL as P
from ml.common import require, sha

RUN = "_dataset_run_id"
KEY = [RUN, "channel"]
ORDER = KEY + ["order_key"]
DATES = pd.date_range(P["start"], periods=P["days"], tz="UTC")
CUSTOMER = "feat_customer_daily"
PRODUCT = "feat_product_daily"
LABEL = "lbl_order_return"
TABLES = {"fact_orders", "fact_order_items", "dim_product", CUSTOMER, PRODUCT, LABEL}


def day(n: int) -> str:
    return DATES[n - 1].date().isoformat()


def utc(col):
    return pd.to_datetime(col, utc=True, format="ISO8601")


def validate_pins(manifest: dict) -> None:
    meta = manifest["identity"]
    require(meta["run_id"] == P["run_id"], "Wrong dataset")
    require(set(manifest["tables"]) == TABLES, "Incomplete snapshot inventory")
    for table in TABLES:
        entry = manifest["tables"][table]
        require(int(entry["snapshot"]) > 0 and entry["rows"] > 0, "Invalid snapshot")
    for name in (CUSTOMER, PRODUCT, LABEL):
        expected = {"gold_publication_id": meta["gold"], "policy": P["feature_policy"]}
        days = range(1, P["days"] + 1)
        if name == LABEL:
            expected.update(policy=P["label_policy"], horizon_days=P["horizon"])
            days = {v[2] for v in P["splits"].values()}
        require(
            meta["provenance"]["lh.gold." + name] == {day(i): expected for i in days},
            f"Wrong pin, policy or missing date for {name}",
        )


def source():
    root = Path(os.environ["RISK_INPUT_ROOT"])
    pointer = json.loads((root / "current.json").read_text())
    folder = root / pointer["directory"]
    path = folder / "manifest.json"
    require(sha(path) == pointer["manifest"], "Input manifest changed")
    manifest = json.loads(path.read_text())
    meta = manifest["identity"]
    require(
        hashlib.sha256(json.dumps(meta, sort_keys=True).encode()).hexdigest() == folder.name,
        "Projection identity changed",
    )
    validate_pins(manifest)

    def read(name):
        file = folder / f"{name}.jsonl.gz"
        entry = manifest["tables"][name]
        require(sha(file) == entry["sha256"], "Corrupt projection")
        chunks = pd.read_json(file, lines=True, convert_dates=False, chunksize=30000)
        df = pd.concat(chunks, ignore_index=True)
        require(len(df) == entry["rows"] and df[RUN].eq(meta["run_id"]).all(), "Wrong run/count")
        if name in (CUSTOMER, PRODUCT, LABEL):
            policy = P["label_policy" if name == LABEL else "feature_policy"]
            require(
                df._policy_version.eq(policy).all()
                and df._gold_publication_id.eq(meta["gold"]).all(),
                "Wrong DP3 row pin",
            )
            df["as_of_ts"] = utc(df.as_of_ts)
            require((df.as_of_ts == utc(df.as_of_date) + pd.Timedelta(days=1)).all(), "Bad cutoff")
            df = df.drop(columns=["_policy_version", "_gold_publication_id"])
        return df

    return manifest, read


def join_history(rows, history, entity):
    keys = KEY + ["as_of_date"]
    entity_key = entity + "_key"
    partitions = history[keys].drop_duplicates()
    check = rows[keys].drop_duplicates().merge(partitions, how="left", on=keys, indicator=True)
    require(check["_merge"].eq("both").all(), f"Missing {entity} partition")
    keys = keys + [entity_key]
    history = history.rename(columns={c: entity + "_" + c for c in history if c not in keys})
    result = rows.merge(history, on=keys, how="left", validate="many_to_one")
    cutoff = result[entity + "_as_of_ts"]
    require((cutoff.isna() | (cutoff <= result.order_ts)).all(), "Future feature")
    return result


def orders(read):
    rows = read("fact_orders")
    rows["order_ts"] = utc(rows.order_ts)
    rows["date"] = rows.order_ts.dt.strftime("%Y-%m-%d")
    require(
        rows.order_key.is_unique
        and rows.groupby("date").size().to_dict()
        == {day(i): P["orders_per_day"] for i in range(1, len(DATES) + 1)},
        "Unexpected order cohort",
    )
    rows = rows.merge(read("fact_order_items"), on=ORDER, how="left", validate="one_to_one")
    rows = rows.merge(
        read("dim_product"), on=KEY + ["product_key"], how="left", validate="many_to_one"
    )
    require(
        rows[["customer_key", "product_key", "category"]].notna().all().all(), "Missing dimension"
    )
    rows = rows.loc[rows.date >= day(P["splits"]["train"][0])].copy()
    rows["as_of_date"] = (rows.order_ts - pd.Timedelta(days=1)).dt.strftime("%Y-%m-%d")
    for entity, name in (("customer", CUSTOMER), ("product", PRODUCT)):
        rows = join_history(rows, read(name), entity)
    return rows


def attach_labels(rows, labels, split, cutoff):
    labels = labels.loc[labels.as_of_date == cutoff].drop(columns="as_of_date")
    joined = rows.merge(labels, on=ORDER, how="left", validate="one_to_one")
    mature = split != "immature"
    end = joined.order_ts + pd.Timedelta(days=P["horizon"])
    require(
        joined.horizon_days.eq(P["horizon"]).all()
        and joined.is_mature.eq(mature).all()
        and ((end < joined.as_of_ts) == mature).all()
        and (joined.order_ts < joined.as_of_ts).all()
        and joined.is_returned.notna().eq(mature).all(),
        "Missing or censored label",
    )
    if mature:
        actual = utc(joined.first_return_ts)
        observed = (actual >= joined.order_ts) & (actual <= end) & (actual < joined.as_of_ts)
        require(joined.is_returned.eq(observed.astype(int)).all(), "Label endpoint mismatch")
    return joined.assign(split=split, label_as_of_date=cutoff)


def build():
    manifest, read = source()
    rows = orders(read)
    labels = read(LABEL)
    sets = []
    sizes = {}
    for split, (first, last, label) in P["splits"].items():
        sub = rows.loc[rows.date.between(day(first), day(last))]
        data = attach_labels(sub, labels, split, day(label))
        sizes[split] = dict(
            start=day(first),
            end=day(last),
            label_date=day(label),
            exclusive_cutoff=str(DATES[label - 1] + pd.Timedelta(days=1)),
            orders=len(data),
            prevalence=None if split == "immature" else float(data.is_returned.mean()),
        )
        sets.append(data)
    result = pd.concat(sets, ignore_index=True)
    require(result.order_key.is_unique, "Overlapping splits")
    return result, dict(source=manifest, splits=sizes, protocol=P)


if __name__ == "__main__":
    import logging

    from ml.common import root, save
    from ml.features import medians, vectorize

    logging.basicConfig(level=logging.INFO)
    rows, manifest = build()
    vectorize(rows, medians(rows.loc[rows.split == "train"]))
    save(root() / "manifest.json", manifest)
    logging.info(json.dumps(dict(event="dataset_validated", splits=manifest["splits"])))
