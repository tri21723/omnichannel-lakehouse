"""Only the explicit model matrix crosses the feature boundary."""

import numpy as np
import pandas as pd
import yaml

from ml.common import HOME, require

CONTRACT = yaml.safe_load((HOME / "contracts/features.yaml").read_text())
FIELDS = {f["name"]: f for f in CONTRACT["features"]}
COLUMNS = list(FIELDS)
CATEGORIES = [k for k, v in FIELDS.items() if v["type"] == "str"]
ORDER = [k for k, v in FIELDS.items() if v["available"] == "order"]


def medians(train: pd.DataFrame) -> dict:
    require(train["split"].eq("train").all(), "Fit requires train rows")
    return {
        f"{ch}/{ccy}": float(v)
        for (ch, ccy), v in train.groupby(["channel", "currency"])["net_amount"].median().items()
    }


def validate(matrix: pd.DataFrame) -> None:
    require(list(matrix) == COLUMNS, "Feature allowlist/order mismatch")
    for k, field in FIELDS.items():
        x = matrix[k]
        if field["type"] == "str":
            require(x.map(lambda s: isinstance(s, str) and bool(s)).all(), "Bad categorical value")
        else:
            require(np.isfinite(x).all() and (x >= 0).all(), f"Invalid feature {k}")
            if field["type"] == "int":
                require((x % 1 == 0).all(), f"Noninteger {k}")
            if "rate" in k or k.endswith("_cold") or k in ("discount_ratio", "weekend"):
                require((x <= 1).all(), f"Out of range {k}")


def vectorize(rows: pd.DataFrame, stats: dict) -> pd.DataFrame:
    out = pd.DataFrame(index=rows.index)
    for k in CATEGORIES + ["total_qty"]:
        out[k] = rows[k].fillna(FIELDS[k]["default"])
    ts = pd.to_datetime(rows["order_ts"], utc=True)
    out["hour_utc"] = ts.dt.hour
    out["weekend"] = (ts.dt.day_of_week >= 5).astype(int)
    out["customer_cold"] = rows.customer_lifetime_order_count.fillna(0).eq(0).astype(int)
    out["product_cold"] = rows.product_orders_30d.fillna(0).eq(0).astype(int)
    price = (rows.channel + "/" + rows.currency).map(stats)
    for name, num, den in [
        ("discount_ratio", rows.discount_amount, rows.gross_amount),
        ("price_index", rows.net_amount, price),
        ("aov_ratio", rows.net_amount, rows.customer_aov_30d),
    ]:
        out[name] = num.div(den.where(den > 0)).fillna(FIELDS[name]["default"])
    for k in COLUMNS:
        if k not in out:
            out[k] = rows[k].fillna(FIELDS[k]["default"])
    out = out[COLUMNS]
    validate(out)
    return out.astype({k: v["type"] for k, v in FIELDS.items()})
