"""Portable, pickle-free inference. Explanations are on the pre-calibration margin."""

import json
from pathlib import Path

import numpy as np
import pandas as pd
from scipy.special import expit

from ml.common import require
from ml.features import CONTRACT, validate, vectorize


def design(x: pd.DataFrame, codec: dict) -> np.ndarray:
    blocks = []
    for k in codec["columns"]:
        if k in codec["categories"]:
            blocks.extend((x[k] == v).to_numpy(dtype=float) for v in codec["categories"][k])
        else:
            blocks.append(x[k].to_numpy(dtype=float))
    return np.column_stack(blocks)


def transform(x, codec):
    return (design(x, codec) - codec["mean"]) / codec["scale"]


class Predictor:
    def __init__(self, bundle: dict):
        self.bundle = bundle
        require(bundle["contract"] == CONTRACT, "Contract mismatch")
        self.tree = None
        if bundle["algorithm"] == "lightgbm":
            import lightgbm as lgb

            self.tree = lgb.Booster(model_str=bundle["tree"])
        else:
            require(bundle["algorithm"] == "logistic", "Unknown estimator")

    @classmethod
    def load(cls, path: Path):
        return cls(json.loads(path.read_text()))

    def margin(self, x):
        validate(x)
        z = transform(x, self.bundle["codec"])
        if self.tree is not None:
            return self.tree.predict(z, raw_score=True, num_threads=1)
        return z @ self.bundle["weights"] + self.bundle["bias"]

    def score(self, x):
        a, b = self.bundle["calibration"]
        return expit(a * self.margin(x) + b)

    def predict_orders(self, orders):
        return self.score(vectorize(orders, self.bundle["medians"]))

    def explain(self, x):
        validate(x)
        codec = self.bundle["codec"]
        z = transform(x, codec)
        if self.tree is not None:
            contributions = self.tree.predict(z, pred_contrib=True, num_threads=1)[:, :-1]
        else:
            contributions = z * self.bundle["weights"]
        totals = {}
        for k, part in zip(codec["expanded"], contributions.T, strict=True):
            totals[k] = totals.get(k, 0) + part
        return [
            decision(row, p, {k: float(a[i]) for k, a in totals.items()}, self.bundle["tiers"])
            for i, (row, p) in enumerate(zip(x.to_dict("records"), self.score(x), strict=True))
        ]


def decision(row, p, parts, tiers):
    reasons = []
    for k, impact in sorted(parts.items(), key=lambda kv: -kv[1]):
        if impact <= 0 or len(reasons) >= 3:
            break
        value = row[k]
        if k.endswith("_cold") and not value:
            continue
        code = k.upper()
        if k.endswith("return_rate_30d") and value >= 0.25:
            code = "HIGH_" + code
        reasons.append(dict(code=code, feature=k, value=value, raw_contribution=impact))
    tier = "high" if p >= tiers[1] else "medium" if p >= tiers[0] else "low"
    action = "review_order" if tier != "low" else "standard_fulfillment"
    if tier != "low" and any(r["code"] == "HIGH_PRODUCT_RETURN_RATE_30D" for r in reasons):
        action = "check_product_quality"
    return dict(probability=float(p), tier=tier, reasons=reasons, action=action)
