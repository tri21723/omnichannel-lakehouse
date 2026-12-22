"""Pure DP5 contract shared by Spark, the inference worker and reconciliation."""

import hashlib
import json
from collections import Counter, defaultdict
from datetime import date, timedelta
from decimal import ROUND_HALF_UP, Decimal

from spark.lib.warehouse_input import normalize_utc_timestamp

PRED = "pred_order_return_risk"
FEATURES = "risk_order_features"
CUSTOMER = "risk_customer_latest"
PRODUCT = "risk_product_latest"
STATE = "risk_export_state"
TABLES = (PRED, FEATURES, CUSTOMER, PRODUCT)
POLICY = "order-time-v1"
RUN = "_dataset_run_id"
PUB = "_scoring_publication_id"
HORIZON = 14


def check(ok: bool, message: str) -> None:
    if not ok:
        raise ValueError(message)


def canonical(obj) -> str:
    return json.dumps(
        obj, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False
    )


def digest(obj) -> str:
    return hashlib.sha256(canonical(obj).encode()).hexdigest()


def prediction_key(row: dict) -> str:
    keys = (
        RUN,
        "channel",
        "order_id",
        "scoring_as_of_date",
        "_model_name",
        "_model_version",
        "_feature_policy_version",
    )
    return digest([str(row[k]) for k in keys])


def exposure(probability, net) -> tuple[str, str]:
    p = Decimal(str(probability))
    amount = Decimal(str(net))
    check(0 <= p <= 1 and amount >= 0, "Invalid risk score or order amount")
    return (
        str(p.quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP)),
        str((p * amount).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)),
    )


def operational(order: dict, cutoff, returned=None) -> tuple[bool, str]:
    placed = normalize_utc_timestamp(order["order_ts"])
    check(placed < cutoff, "Future order")
    due = placed + timedelta(days=HORIZON)
    mature = due < cutoff
    if order["is_deleted"]:
        return mature, "DELETED"
    if order["status"].upper() in {"CANCELLED", "CANCELED"}:
        return mature, "CANCELLED"
    if returned is not None:
        observed = normalize_utc_timestamp(returned)
        check(observed >= placed, "Return before order")
        if observed < cutoff and observed <= due:
            return mature, "RETURNED"
    return mature, "CLOSED_NO_RETURN" if mature else "OPEN"


def normalize(row: dict) -> dict:
    row = row.copy()
    for k in ("scoring_as_of_date", "feature_as_of_date"):
        row[k] = str(row[k])
    row["order_ts"] = normalize_utc_timestamp(row["order_ts"]).isoformat(timespec="microseconds")
    for k in ("net_amount", "expected_refund_amount", "risk_score"):
        row[k] = format(Decimal(str(row[k])), ".4f" if k == "risk_score" else ".2f")
    return row


def validate_prediction(row: dict, pins: dict) -> None:
    model = pins["model"]
    day = date.fromisoformat(pins["day"])
    placed = normalize_utc_timestamp(row["order_ts"]).date()
    mature = placed + timedelta(days=HORIZON) <= day
    state = row["operational_state"]
    check(
        row[RUN] == pins["run"]
        and row[PUB] == digest(pins)
        and row["scoring_as_of_date"] == pins["day"]
        and row["_model_name"] == model["name"]
        and row["_model_version"] == model["version"]
        and row["_mlflow_run_id"] == model["run_id"]
        and row["_feature_policy_version"] == model["feature"]
        and row["_decision_policy_version"] == model["decision"]
        and row["_gold_publication_id"] == pins["gold"]
        and row["_dp3_publication_id"] == pins["dp3"]
        and row["_policy_version"] == POLICY,
        "Prediction pin mismatch",
    )
    check(
        row["prediction_key"] == prediction_key(row)
        and row["_record_hash"] == digest({k: v for k, v in row.items() if k != "_record_hash"}),
        "Prediction digest mismatch",
    )
    check(
        row["horizon_days"] == HORIZON
        and row["feature_as_of_date"] == (placed - timedelta(days=1)).isoformat()
        and pins["start"] <= placed.isoformat() <= pins["day"]
        and row["order_date_key"] == int(placed.strftime("%Y%m%d"))
        and row["is_mature"] == mature
        and state in {"DELETED", "CANCELLED", "RETURNED", "CLOSED_NO_RETURN" if mature else "OPEN"},
        "Prediction timing mismatch",
    )
    check(
        row["currency"] in {"USD", "VND"}
        and row["risk_tier"] in {"low", "medium", "high"}
        and 0 <= Decimal(row["risk_score"]) <= 1
        and 0 <= Decimal(row["expected_refund_amount"]) <= Decimal(row["net_amount"]),
        "Invalid prediction values",
    )


def evidence(rows: list[dict]) -> dict:
    return dict(rows=len(rows), hash=digest(sorted(digest(row) for row in rows)))


def reconcile(payload: dict, pins: dict) -> dict:
    predictions = payload[PRED]
    vectors = {r["prediction_key"]: r for r in payload[FEATURES]}
    count = len(predictions)
    check(
        count > 0
        and count
        == pins["orders"]
        == len(vectors)
        == len(payload[FEATURES])
        == len({r["order_key"] for r in predictions})
        == len({(r["channel"], r["order_id"]) for r in predictions}),
        "Duplicate or missing order",
    )
    open_totals = defaultdict(Decimal)
    totals = defaultdict(Decimal)
    for row in predictions:
        validate_prediction(row, pins)
        data = vectors.pop(row["prediction_key"])
        check(digest(data["features"]) == row["_feature_hash"], "Feature hash mismatch")
        score, value = exposure(data["contributions"]["probability"], row["net_amount"])
        check(
            (score, value) == (row["risk_score"], row["expected_refund_amount"]),
            "Rounding mismatch",
        )
        totals[row["currency"]] += Decimal(value)
        if row["operational_state"] == "OPEN":
            open_totals[row["currency"]] += Decimal(value)
    for table, key in ((CUSTOMER, "customer_id"), (PRODUCT, "product_id")):
        items = payload[table]
        check(items and len(items) == len({(r["channel"], r[key]) for r in items}), "Latest keys")
        for r in items:
            check(
                r[RUN] == pins["run"]
                and r[PUB] == digest(pins)
                and r["as_of_date"] == pins["day"]
                and r["_feature_hash"] == digest(r["features"])
                and r["_feature_policy_version"] == pins["model"]["feature"],
                "Latest pin mismatch",
            )
    return dict(
        tables={k: evidence(payload[k]) for k in TABLES},
        states=dict(Counter(r["operational_state"] for r in predictions)),
        exposure={k: str(v) for k, v in totals.items()},
        open_exposure={k: str(v) for k, v in open_totals.items()},
    )
