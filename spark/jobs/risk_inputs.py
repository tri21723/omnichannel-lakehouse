"""Read the verified M1B snapshot set under the shared driver lock, without exposing Bronze."""

import argparse
import gzip
import hashlib
import json
import logging
import os
import tempfile
from pathlib import Path

from spark.lib.bronze import event, save_state
from spark.lib.fixture_contract import END, ML, ROOT, check_dates, digest, ledger
from spark.lib.session import get_spark
from spark.lib.silver_publish import frame_at, summary

GOLD = {
    "fact_orders": "order_key customer_key order_ts currency fulfillment_type total_qty "
    "gross_amount discount_amount net_amount",
    "fact_order_items": "order_key product_key",
    "dim_product": "product_key category",
}
DP3 = {
    "feat_customer_daily": "customer_key orders_7d orders_30d returned_orders_30d "
    "return_rate_30d aov_30d lifetime_order_count",
    "feat_product_daily": "product_key orders_7d orders_30d return_count_7d return_count_30d "
    "return_rate_30d",
    "lbl_order_return": "order_key horizon_days is_mature is_returned "
    "refund_amount first_return_ts",
}


def sha(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def export(root: Path) -> None:
    pins = json.loads((ROOT / "verified.json").read_text())
    layers = {k: ledger(k, pins[k]) for k in ("gold", "dp3")}
    run = layers["dp3"]["runs"][ML]
    check_dates(run, pins["gold"])
    identity = dict(
        run_id=ML,
        gold=pins["gold"],
        dp3=pins["dp3"],
        provenance=run["table_date_provenance"],
        projection={**GOLD, **DP3},
    )
    target = root / digest(identity)
    root.mkdir(parents=True, exist_ok=True)
    if target.exists():
        manifest = json.loads((target / "manifest.json").read_text())
        if manifest["identity"] != identity or any(
            sha(target / f"{name}.jsonl.gz") != manifest["tables"][name]["sha256"]
            for name in identity["projection"]
        ):
            raise ValueError("Corrupt training input cache")
    else:
        spark = get_spark(app_name="risk-inputs")
        try:
            with tempfile.TemporaryDirectory(dir=root) as temp:
                folder = Path(temp)
                tables = {}
                for name, cols in identity["projection"].items():
                    layer = "gold" if name in GOLD else "dp3"
                    table = f"lh.gold.{name}"
                    evidence = layers[layer]["tables"][table]
                    df = frame_at(spark, table, evidence, spark.table(table).schema)
                    if summary(df) != evidence["content"]:
                        raise ValueError(f"Input differs from committed {table}")
                    if layer == "dp3":
                        cols += " as_of_date as_of_ts _gold_publication_id _policy_version"
                    data = df.filter(df["_dataset_run_id"] == ML).select(
                        "_dataset_run_id", "channel", *cols.split()
                    )
                    file = folder / f"{name}.jsonl.gz"
                    count = 0
                    with gzip.open(file, "wt", encoding="utf8", compresslevel=1) as stream:
                        for line in data.toJSON().toLocalIterator():
                            stream.write(line + "\n")
                            count += 1
                    tables[name] = dict(snapshot=evidence["snapshot"], sha256=sha(file), rows=count)
                    event("risk_input", table=name, rows=count)
                save_state(folder / "manifest.json", dict(identity=identity, tables=tables))
                folder.rename(target)
        finally:
            spark.stop()
    save_state(
        root / "current.json", dict(directory=target.name, manifest=sha(target / "manifest.json"))
    )
    event("risk_inputs_ready", directory=target.name)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-date", required=True, choices=[END.isoformat()])
    parser.add_argument("--mode", required=True, choices=["incremental"])
    parser.parse_args()
    export(Path(os.environ["RISK_INPUT_ROOT"]))
