"""Rebuild vectors from raw order data and pinned previous-day history."""

import json
from decimal import ROUND_HALF_UP, Decimal
from functools import lru_cache
from threading import Lock

from fastapi import HTTPException

from app.services.store import CACHE, digest
from ml.common import require, sha

lock = Lock()


def available(rec):
    path = CACHE / rec["publication_id"]
    try:
        meta = json.loads((path / "cache.json").read_text())
        return (
            meta["model"] == rec["pins"]["model"]["sha256"] == sha(path / "bundle.json")
            and (path / "history.json").is_file()
        )
    except (OSError, ValueError, KeyError):
        return False


@lru_cache(maxsize=2)
def load(pid, version, checksum):
    from ml.inference import Predictor

    path = CACHE / pid
    meta = json.loads((path / "cache.json").read_text())
    require(
        meta["version"] == version
        and sha(path / "bundle.json") == checksum
        and sha(path / "history.json") == meta["history"],
        "Cache mismatch",
    )
    return Predictor.load(path / "bundle.json"), json.loads((path / "history.json").read_text())


def score(rec, orders, qty=None, discount=None):
    import pandas as pd

    from ml.features import vectorize

    if not available(rec):
        raise HTTPException(503, "Model unavailable")
    model = rec["pins"]["model"]
    with lock:
        try:
            predictor, history = load(rec["publication_id"], model["version"], model["sha256"])
            raw = []
            for o in orders:
                gross = Decimal(o["gross_amount"])
                amount = Decimal(o["discount_amount"])
                if qty is not None or discount is not None:
                    ratio = amount / gross if gross else Decimal(0)
                    gross = gross * (qty or o["total_qty"]) / o["total_qty"]
                    amount = (
                        gross * (ratio if discount is None else Decimal(str(discount)))
                    ).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
                raw.append(
                    dict(
                        o.get("latest", history[o["order_key"]]),
                        channel=o["channel"],
                        category=o["category"],
                        fulfillment_type=o["fulfillment_type"],
                        order_ts=o["order_ts"],
                        total_qty=qty or o["total_qty"],
                        currency=o["currency"],
                        gross_amount=float(gross),
                        discount_amount=float(amount),
                        net_amount=float(gross - amount),
                    )
                )
            frame = pd.DataFrame(raw)
            for key in history[orders[0]["order_key"]]:
                frame[key] = pd.to_numeric(frame[key])
            x = vectorize(frame, predictor.bundle["medians"])
            results = []
            for row, vec, why in zip(raw, x.to_dict("records"), predictor.explain(x), strict=True):
                results.append(
                    dict(
                        **why,
                        features=vec,
                        feature_hash=digest(vec),
                        net_amount=row["net_amount"],
                        version=model["version"],
                        publication=rec["publication_id"],
                    )
                )
            return results
        except (ValueError, KeyError, OSError, RuntimeError) as exc:
            raise HTTPException(503, "Pinned inputs unavailable") from exc
