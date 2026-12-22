from datetime import date, datetime, timedelta
from typing import Annotated, Literal

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel, ConfigDict, Field

from app.services.scoring import score
from app.services.store import PREFIX, context, digest, rows, transaction

router = APIRouter(prefix="/api/v1/risk-guard")
# One row per order, even with multiple items.
SOURCE = f""" FROM {PREFIX}pred_order_return_risk p
 JOIN fact_orders o USING (_dataset_run_id,order_key)
 JOIN (SELECT i.order_key,i._dataset_run_id, CASE
      WHEN count(distinct d.category)=1 THEN min(d.category) ELSE 'Mixed' END category
   FROM fact_order_items i JOIN dim_product d USING (_dataset_run_id,product_key)
   GROUP BY i._dataset_run_id,i.order_key) a ON a._dataset_run_id=p._dataset_run_id
     AND a.order_key=p.order_key """
FIELDS = """p.order_id,p.channel,p.order_ts,p.currency,p.net_amount,p.operational_state,
 p.risk_score,p.risk_tier,p.expected_refund_amount,p.top_reason_1,p.recommended_action,a.category,
 p.order_ts+interval '14 days' as due,
 extract(epoch from (p.order_ts+interval '14 days'-(p.scoring_as_of_date+1)::timestamp))
 /3600 as hours_left"""
DETAIL = f"""SELECT {FIELDS},p.order_key,p._feature_hash,p.feature_as_of_date,p._model_version,
 p._decision_policy_version,p._feature_policy_version,o.total_qty,o.gross_amount,o.discount_amount,
 o.fulfillment_type,f.features,f.contributions {SOURCE}
 JOIN {PREFIX}risk_order_features f ON p.prediction_key=f.prediction_key
 WHERE p._dataset_run_id=%s AND p._scoring_publication_id=%s"""


@router.get("/orders")
def queue(
    run_id: str,
    k: Annotated[int, Query(ge=1, le=3000)] = 100,
    page: Annotated[int, Query(ge=1)] = 1,
    size: Annotated[int, Query(ge=1, le=100)] = 20,
    channel: str = "",
    category: str = "",
    tier: Literal["", "low", "medium", "high"] = "",
    currency: Literal["", "USD", "VND"] = "",
    sort: Literal["risk", "exposure", "deadline"] = "risk",
):
    if sort == "exposure" and not currency:
        raise HTTPException(422, "Choose one currency")
    order = {
        "risk": "risk_score DESC",
        "deadline": "due",
        "exposure": "expected_refund_amount DESC",
    }[sort] + ", channel,order_id"
    with transaction() as cur:
        _, rec = context(cur, run_id)
        params = [run_id, rec["publication_id"]]
        where = " WHERE p._dataset_run_id=%s AND p._scoring_publication_id=%s"
        where += " AND p.operational_state='OPEN'"
        for col, val in [
            ("p.channel", channel),
            ("a.category", category),
            ("p.risk_tier", tier),
            ("p.currency", currency),
        ]:
            if val:
                where += f" AND {col}=%s"
                params.append(val)
        data = rows(
            cur,
            f"""WITH eligible AS (SELECT {FIELDS} {SOURCE} {where})
        SELECT *,count(*) OVER() AS matched FROM eligible ORDER BY {order} LIMIT %s""",
            *params,
            k,
        )
        totals = {}
        for row in data:
            c = row["currency"]
            totals[c] = totals.get(c, 0) + row["expected_refund_amount"]
        return dict(
            matched=data[0]["matched"] if data else 0,
            selected=len(data),
            totals=totals,
            items=data[(page - 1) * size : page * size],
        )


def find(cur, run_id, channel, order_id):
    _, rec = context(cur, run_id)
    data = rows(
        cur,
        DETAIL + " AND p.channel=%s AND p.order_id=%s",
        run_id,
        rec["publication_id"],
        channel,
        order_id,
    )
    if not data:
        raise HTTPException(404, "Order not found")
    return rec, data[0]


@router.get("/orders/{channel}/{order_id}")
def detail(run_id: str, channel: str, order_id: str):
    with transaction() as cur:
        rec, order = find(cur, run_id, channel, order_id)
        return {k: v for k, v in order.items() if k not in ("order_key", "_feature_hash")}


class Scenario(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    run_id: str
    channel: str
    order_id: str
    next_day: bool = False
    qty: int | None = Field(None, ge=1, le=999)
    discount: float | None = Field(None, ge=0, le=1, allow_inf_nan=False)


@router.post("/simulate")
def simulate(body: Scenario):
    with transaction() as cur:
        rec, order = find(cur, body.run_id, body.channel, body.order_id)
        if body.next_day:
            future_order(cur, rec, order)
    result = score(rec, [order], body.qty, body.discount)[0]
    return dict(result, feature_day=order["feature_as_of_date"], order_ts=order["order_ts"])


def future_order(cur, rec, order):
    pins = rec["pins"]
    data = rows(
        cur,
        f"""SELECT c.features AS customer, p.features AS product,
      c._feature_hash ch, p._feature_hash ph
      FROM fact_orders o JOIN fact_order_items i USING (_dataset_run_id,order_key)
      JOIN {PREFIX}risk_customer_latest c
        ON (c._dataset_run_id,c.channel,c.customer_id)=(o._dataset_run_id,o.channel,o.customer_id)
      JOIN {PREFIX}risk_product_latest p
        ON (p._dataset_run_id,p.channel,p.product_id)=(i._dataset_run_id,i.channel,i.product_id)
      WHERE o._dataset_run_id=%s AND o.order_key=%s AND c._scoring_publication_id=%s
        AND c._scoring_publication_id=p._scoring_publication_id
        AND c.as_of_date=p.as_of_date AND c.as_of_date=%s""",
        pins["run"],
        order["order_key"],
        rec["publication_id"],
        pins["day"],
    )
    if len(data) != 1 or any(
        digest(data[0][k]) != data[0][h] for k, h in [("customer", "ch"), ("product", "ph")]
    ):
        raise HTTPException(409, "Missing latest features")
    order["latest"] = {
        entity + "_" + k: v
        for entity in ("customer", "product")
        for k, v in data[0][entity].items()
    }
    end = date.fromisoformat(pins["day"])
    order["feature_as_of_date"] = end
    order["order_ts"] = datetime.combine(end + timedelta(days=1), order["order_ts"].timetz())
