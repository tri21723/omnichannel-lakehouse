import json
import os
from urllib.request import urlopen

from fastapi import APIRouter, HTTPException

from app.services.scoring import available
from app.services.store import CACHE, PREFIX, SCOPE, context, digest, rows, runs, transaction
from ml.common import PROTOCOL
from spark.lib.trino_http import run

router = APIRouter()
TRINO = os.environ["RISK_TRINO_URL"]


def trino_up():
    try:
        with urlopen(TRINO + "/v1/info", timeout=0.8) as resp:
            return not json.load(resp)["starting"]
    except (OSError, ValueError, KeyError):
        return False


@router.get("/healthz")
def health():
    with transaction() as cur:
        ready = [key for key in runs(cur) if (r := context(cur, key, False)[1]) and available(r)]
    return dict(postgres=True, simulation=ready, trino=trino_up(), scope=SCOPE)


@router.get("/api/v1/provenance")
def provenance(run_id: str | None = None):
    with transaction() as cur:
        datasets = runs(cur)
        if run_id is None:
            return [
                dict(run_id=k, day=m["run_date"], risk=bool(context(cur, k, False)[1]))
                for k, m in datasets.items()
            ]
        meta, rec = context(cur, run_id, False)
        return dict(
            run_id=run_id,
            scope=SCOPE,
            start=meta["window_start"],
            end=meta["window_end"],
            day=meta["run_date"],
            gold=meta["gold_publication_id"],
            simulation=bool(rec and available(rec)),
            risk=(
                None
                if not rec
                else dict(
                    publication=rec["publication_id"],
                    snapshot=str(rec["snapshot"]),
                    dp3=rec["pins"]["dp3"],
                    version=rec["pins"]["model"]["version"],
                    model=rec["pins"]["model"]["name"],
                    mlflow_run_id=rec["pins"]["model"]["run_id"],
                    snapshots={k: str(v) for k, v in rec["pins"]["snapshots"].items()},
                )
            ),
        )


@router.get("/api/v1/ablation/report")
def report(run_id: str):
    with transaction() as cur:
        _, rec = context(cur, run_id)
    try:
        data = json.loads((CACHE / rec["publication_id"] / "report.json").read_text())
        if digest(data) == rec["pins"]["model"]["report_hash"]:
            return {
                **{
                    k: data[k]
                    for k in [
                        "algorithm",
                        "experiment",
                        "name",
                        "version",
                        "seed",
                        "results",
                        "protocol",
                        "quality_passed",
                    ]
                },
                "splits": PROTOCOL["splits"],
            }
    except (OSError, ValueError, KeyError):
        pass
    raise HTTPException(503, "Report unavailable")


@router.get("/api/v1/lakehouse/snapshots")
def snapshots(run_id: str):
    with transaction() as cur:
        _, rec = context(cur, run_id)
    result = {}
    try:
        for table, snap in [
            ("fact_orders", rec["pins"]["snapshots"]["fact_orders"]),
            (PREFIX + "pred_order_return_risk", rec["snapshot"]),
        ]:
            result[table] = run(
                f"SELECT CAST(snapshot_id AS varchar) id, committed_at, operation "
                f'FROM iceberg.gold."{table}$snapshots" WHERE snapshot_id={int(snap)}',
                TRINO,
                timeout=5,
            ).dicts()
        return result
    except (OSError, RuntimeError, ValueError) as exc:
        raise HTTPException(503, "Snapshot inspector unavailable") from exc


@router.get("/api/v1/control-tower/summary")
def summary(run_id: str):
    with transaction() as cur:
        meta, _ = context(cur, run_id, False)
        data = rows(
            cur,
            """WITH grouped AS (
        SELECT i.order_key, CASE WHEN count(distinct d.category)=1
          THEN min(d.category) ELSE 'Mixed' END category,
          CASE WHEN count(distinct i.seller_id)=1 THEN min(i.seller_id) ELSE 'Mixed' END seller
        FROM fact_order_items i JOIN dim_product d USING (_dataset_run_id,product_key)
        WHERE i._dataset_run_id=%s GROUP BY i.order_key
        ), events AS (
        SELECT order_key,min(return_ts) ts FROM fact_returns
          WHERE _dataset_run_id=%s AND return_ts<%s GROUP BY order_key
        ), facts AS (
        SELECT o.order_ts::date AS day,o.channel,o.currency,g.category,g.seller,
          1 n,o.net_amount sales,0 refund,
            (o.order_ts+interval '14 days'<%s) mature,
            e.ts BETWEEN o.order_ts AND o.order_ts+interval '14 days' returned
        FROM fact_orders o LEFT JOIN grouped g USING(order_key) LEFT JOIN events e USING(order_key)
        WHERE o._dataset_run_id=%s AND NOT o.is_deleted
          AND upper(o.status) NOT IN ('CANCELLED','CANCELED')
        UNION ALL
        SELECT r.return_ts::date,r.channel,r.currency,d.category,d.seller_id,0,0,
          r.refund_amount,false,false
        FROM fact_returns r JOIN dim_product d USING(_dataset_run_id,product_key)
          WHERE r._dataset_run_id=%s)
        SELECT currency,day,channel,category,seller,sum(n) orders,sum(sales) sales,
          sum(refund) refund,sum(sales-refund) net,
          count(*) FILTER(WHERE mature) mature,count(*) FILTER(WHERE mature AND returned) returned
        FROM facts GROUP BY GROUPING SETS
          ((currency),(currency,day),(currency,channel),(currency,category),(currency,seller))
        ORDER BY currency,day,channel,category,seller""",
            run_id,
            run_id,
            meta["window_end"],
            meta["window_end"],
            run_id,
            run_id,
        )
        result = {k: [] for k in ("total", "day", "channel", "category", "seller")}
        for row in data:
            result[
                next(
                    (k for k in ("day", "channel", "category", "seller") if row[k] is not None),
                    "total",
                )
            ].append(row)
        return result
