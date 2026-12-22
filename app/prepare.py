"""Extract only approved D-1 aggregates and the verified model for an offline API."""

import json
import os
import shutil
import sys
from datetime import date, timedelta
from pathlib import Path

from app.services.store import CACHE, digest
from ml.common import require, save, sha
from ml.report import cached


def prepare(run: str) -> None:
    root = Path(os.environ["RISK_SCORING_ROOT"]) / "candidate"
    record = json.loads((root / "ledger.json").read_text())["runs"][run]
    pins = record["pins"]
    model = pins["model"]
    pid = digest(pins)
    require(
        record["status"] == "completed" and pid == record["publication_id"], "Invalid M3 ledger"
    )
    folder = root / "attempts" / digest([run, pins["day"], model["version"]])
    hashes = json.loads((folder / "extracted.json").read_text())

    def read(name):
        path = folder / (name + ".jsonl")
        require(sha(path) == hashes[name], "M3 input digest mismatch")
        with path.open() as lines:
            for line in lines:
                row = json.loads(line)
                require(row["_dataset_run_id"] == run, "Mixed datasets")
                yield row

    products = {r["order_key"]: r["product_key"] for r in read("fact_order_items")}
    history = {}
    for entity, fields in (
        (
            "customer",
            "orders_7d orders_30d returned_orders_30d return_rate_30d lifetime_order_count aov_30d",
        ),
        ("product", "orders_7d orders_30d return_count_7d return_count_30d return_rate_30d"),
    ):
        wanted = {}
        for order in read("fact_orders"):
            key = order["order_key"]
            day = str(date.fromisoformat(order["order_ts"][:10]) - timedelta(days=1))
            identity = order["customer_key"] if entity == "customer" else products[key]
            wanted.setdefault((day, order["channel"], identity), []).append(key)
            history.setdefault(key, {}).update({entity + "_" + f: None for f in fields.split()})
        for row in read("feat_" + entity + "_daily"):
            for key in wanted.get((row["as_of_date"], row["channel"], row[entity + "_key"]), []):
                history[key].update({entity + "_" + f: row.get(f) for f in fields.split()})
    report = cached(model["version"])["report"]
    require(
        digest(report) == model["report_hash"] and sha(folder / "bundle.json") == model["sha256"],
        "Model or report drift",
    )
    out = CACHE / pid
    save(out / "history.json", history)
    save(out / "report.json", report)
    shutil.copyfile(folder / "bundle.json", out / "bundle.tmp")
    (out / "bundle.tmp").replace(out / "bundle.json")
    save(
        out / "cache.json",
        dict(history=sha(out / "history.json"), model=model["sha256"], version=model["version"]),
    )
    print(json.dumps(dict(publication=pid, orders=len(history))))


if __name__ == "__main__":
    prepare(sys.argv[1])
