"""Frozen M1B calendar and immutable publication references."""

import hashlib
import json
from datetime import date, datetime, timedelta
from pathlib import Path

BASE = {"186ae107d0793d2ee237": 375, "b1e64afaff0176de180a": 15000, "5f552019ee41c24af95f": 300}
ML = "a357ac39beb97a574d58"
END = date(2026, 4, 30)
HORIZON = 14
LABEL_DAYS = (71, 92, 120)
SIZES = (7, 30, 60, 120)
ROOT = Path("/runtime/ml")
LAYERS = ("silver", "gold", "dp3", "warehouse")


def calendar(end: date, count: int) -> list[str]:
    return [(end - timedelta(days=i)).isoformat() for i in reversed(range(count))]


DAYS = calendar(END, 120)
LABELS = [DAYS[n - 1] for n in LABEL_DAYS]
FEATURES = ("feat_customer_daily", "feat_product_daily")
LABEL = "lbl_order_return"


def digest(data: dict) -> str:
    return hashlib.sha256(json.dumps(data, sort_keys=True).encode()).hexdigest()


def ledger(layer: str, pin: str | None = None) -> dict:
    kind = "export" if layer == "warehouse" else "publication"
    folder = ROOT.parent / layer / kind
    path = folder / "ledger.json"
    if not pin and not path.exists():
        return {}
    if not pin:
        current = json.loads(path.read_text())
        pin = digest(current)
    data = json.loads((folder / f"{kind}-{pin}.json").read_text())
    if digest(data) != pin or data["status"] != "completed":
        raise ValueError(f"Invalid {layer} archive")
    return data


def check_dates(meta: dict, pub: str) -> None:
    from spark.lib.dp3_publish import scopes_are_current

    for names, days in ((FEATURES, DAYS), ([LABEL], LABELS)):
        if not scopes_are_current(meta, names, days, pub, HORIZON, "full"):
            raise ValueError("Unexpected DP3 dates, policy, horizon or Gold pin")


def check_export(meta: dict, pub: str) -> None:
    from spark.lib.warehouse_input import compute_export_window

    window = tuple(datetime.fromisoformat(meta[k]) for k in ("window_start", "window_end"))
    if (
        meta["gold_publication_id"] != pub
        or meta["run_date"] != END.isoformat()
        or window != compute_export_window(END)
        or meta["tables"]["warehouse.fact_orders"]["rows"] != 6000
    ):
        raise ValueError("Unexpected DP4 pin or 30-day window")
