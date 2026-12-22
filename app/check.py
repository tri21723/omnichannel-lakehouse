"""Test actual HTTP endpoints and independently compare each reconstructed order to DP5."""

import json
import os
import sys
import time
from statistics import median
from urllib.error import HTTPError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen

from app.routers.risk import DETAIL
from app.services.scoring import score
from app.services.store import CACHE, SCOPE, context, rows, transaction
from ml.common import require, save


def call(path="", body=None, status=200, **params):
    url = (
        os.environ["RISK_APP_URL"]
        + ("/api/v1/" + path if path else "/healthz")
        + "?"
        + urlencode(params)
    )
    req = Request(
        url,
        json.dumps(body).encode() if body else None,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urlopen(req, timeout=25) as result:
            require(result.status == status, "Unexpected HTTP success")
            return json.load(result)
    except HTTPError as exc:
        if exc.code != status:
            raise RuntimeError(f"{path}: HTTP {exc.code} expected {status}") from exc


def test(run, parity):
    health = call()
    require(health["scope"] == SCOPE and run in health["simulation"], "Unavailable publication")
    with transaction() as cur:
        perm = rows(
            cur,
            """SELECT has_schema_privilege('walmart','USAGE') AS pii,
        has_table_privilege('warehouse.fact_orders','UPDATE,INSERT,DELETE') AS writes,
        has_table_privilege('warehouse.dim_customer','SELECT') AS customer""",
        )[0]
        require(not any(perm.values()), "Excessive role permissions")
        _, rec = context(cur, run)
        orders = rows(cur, DETAIL + " ORDER BY p.channel,p.order_id", run, rec["publication_id"])
    require(len(orders) == rec["pins"]["orders"] > 0, "Missing orders")
    summary = "control-tower/summary"
    queue = "risk-guard/orders"
    simulate = "risk-guard/simulate"
    datasets = call("provenance")
    call(queue, status=422)
    call(queue, status=422, run_id=run, sort="exposure")
    call(summary, run_id="unknown", status=404)
    totals = call(summary, run_id=run)["total"]
    require(
        {t["currency"] for t in totals} == {"USD", "VND"}
        and sum(t["orders"] for t in totals) == len(orders),
        "Currency or order mismatch",
    )
    top = call(queue, run_id=run, k=50)
    require(
        top["matched"] == rec["evidence"]["states"]["OPEN"]
        and top["selected"] == 50
        and all(o["operational_state"] == "OPEN" for o in top["items"]),
        "Queue mismatch",
    )
    for ccy in ("USD", "VND"):
        group = call(queue, run_id=run, sort="exposure", currency=ccy, k=15)
        values = [x["expected_refund_amount"] for x in group["items"]]
        require(
            set(group["totals"]) == {ccy} and values == sorted(values, reverse=True),
            "Invalid currency ranking",
        )
    item = top["items"][0]
    filtered = call(
        queue,
        run_id=run,
        k=1,
        category=item["category"],
        channel=item["channel"],
        tier=item["risk_tier"],
    )
    require(
        filtered["items"][0] == item or filtered["items"][0]["order_id"] == item["order_id"],
        "Unstable rank",
    )
    detail = queue + "/" + quote(item["channel"], safe="") + "/" + quote(item["order_id"], safe="")
    require("email" not in json.dumps(call(detail, run_id=run)), "Unexpected identity")
    for other in datasets:
        if not other["risk"]:
            call(summary, run_id=other["run_id"])
            call(detail, run_id=other["run_id"], status=409)
    require(call("ablation/report", run_id=run)["quality_passed"], "Quality gate failed")
    if health["trino"]:
        require(all(call("lakehouse/snapshots", run_id=run).values()), "Missing snapshot")
    first = dict(run_id=run, channel=item["channel"], order_id=item["order_id"])
    call(simulate, dict(first, qty=0), status=422)
    call(simulate, dict(first, discount=2), status=422)
    call(simulate, dict(first, email="x"), status=422)
    start = time.perf_counter()
    base = call(simulate, first)
    cold = round(1000 * (time.perf_counter() - start), 1)
    future = call(simulate, dict(first, next_day=True))
    require(future["feature_day"] == rec["pins"]["day"], "Latest feature cutoff drift")
    changed = call(simulate, dict(first, qty=7, discount=0.2))
    require(
        changed["features"]["total_qty"] == 7
        and base["publication"] == changed["publication"] == rec["publication_id"],
        "Scenario mismatch",
    )
    max_delta = 0

    def compare(o, r):
        require(
            o["_feature_hash"] == r["feature_hash"]
            and o["features"] == r["features"]
            and r["publication"] == rec["publication_id"],
            "Vector drift",
        )
        diff = abs(float(o["contributions"]["probability"]) - r["probability"])
        require(diff < 1e-6, "Score drift")
        return diff

    for i in range(0, len(orders), 500):
        batch = orders[i : i + 500]
        for o, r in zip(batch, score(rec, batch), strict=True):
            max_delta = max(max_delta, compare(o, r))
    samples = orders[:: max(1, len(orders) // 50)]
    for o in samples:
        result = call(simulate, dict(run_id=run, channel=o["channel"], order_id=o["order_id"]))
        max_delta = max(max_delta, compare(o, result))
    timing = {}
    for name, fn in [
        ("queue", lambda: call(queue, run_id=run)),
        ("summary", lambda: call(summary, run_id=run)),
        ("simulation", lambda: call(simulate, first)),
    ]:
        times = []
        for _ in range(20):
            start = time.perf_counter()
            fn()
            times.append(1000 * (time.perf_counter() - start))
        timing[name] = dict(p50=round(median(times), 1), p95=round(sorted(times)[18], 1))
    proof = dict(
        publication=rec["publication_id"],
        artifact=rec["pins"]["model"]["sha256"],
        orders=len(orders),
        http=len(samples),
        max_delta=max_delta,
    )
    if parity:
        require(SCOPE == "candidate", "Expected candidate scope")
        save(CACHE / rec["publication_id"] / "parity.json", proof)
    print(
        json.dumps(
            dict(event="risk_api_verified", proof=proof, first_ms=cold, warm_ms=timing, scope=SCOPE)
        )
    )


if __name__ == "__main__":
    test(sys.argv[1], "--parity" in sys.argv)
