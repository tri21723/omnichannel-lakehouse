"""Daily review budget, discrimination, probability calibration and currency-safe capture."""

import numpy as np
import pandas as pd
from sklearn.metrics import average_precision_score, brier_score_loss, roc_auc_score

from ml.common import PROTOCOL as P
from ml.common import require


def ratio(num, den):
    return float(num / den) if den else None


def ranking(frame: pd.DataFrame, k: int) -> dict:
    ordered = frame.sort_values(["date", "score", "order_key"], ascending=[True, False, True])
    picked = ordered.groupby("date").head(k)
    hits = int(picked.is_returned.sum())
    positives = int(frame.is_returned.sum())
    capture = {}
    for currency, sub in frame.groupby("currency"):
        total = int((sub.refund_amount * 100).round().sum())
        value = int((picked.loc[picked.currency == currency, "refund_amount"] * 100).round().sum())
        capture[currency] = dict(captured_cents=value, total_cents=total, ratio=ratio(value, total))
    return dict(
        k=k,
        days=int(frame.date.nunique()),
        selected=len(picked),
        hits=hits,
        positives=positives,
        precision=ratio(hits, len(picked)),
        recall=ratio(hits, positives),
        lift=ratio(hits * len(frame), len(picked) * positives),
        refund=capture,
    )


def metrics(frame, scores):
    y = frame.is_returned.astype(int).to_numpy()
    scores = np.asarray(scores)
    require(np.isfinite(scores).all() and ((scores >= 0) & (scores <= 1)).all(), "Invalid score")
    bins = np.minimum((scores * 10).astype(int), 9)
    curve = []
    for b in range(10):
        mask = bins == b
        if mask.any():
            curve.append(
                dict(
                    bin=b,
                    n=int(mask.sum()),
                    p=float(scores[mask].mean()),
                    observed=float(y[mask].mean()),
                )
            )
    return dict(
        n=len(y),
        prevalence=float(y.mean()),
        roc_auc=float(roc_auc_score(y, scores)) if y.min() != y.max() else None,
        pr_auc=float(average_precision_score(y, scores)) if y.sum() else None,
        brier=float(brier_score_loss(y, scores)),
        ece=sum(r["n"] * abs(r["observed"] - r["p"]) for r in curve) / len(y),
        curve=curve,
        ranking=ranking(frame.assign(score=scores), P["k"]),
    )


def evaluate(frame, scores):
    indexed = frame.reset_index(drop=True)
    result = metrics(indexed, scores)
    result["channels"] = {
        ch: metrics(sub, np.asarray(scores)[sub.index]) for ch, sub in indexed.groupby("channel")
    }
    return result


def gate(report, baseline):
    return bool(
        report["roc_auc"] is not None
        and report["roc_auc"] >= P["gate"]["auc"]
        and report["brier"] < baseline["brier"]
        and (report["ranking"]["lift"] or 0) >= P["gate"]["min_lift"]
    )
