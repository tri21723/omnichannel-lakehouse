"""Reproducible synthetic orders; no wall clock or process-randomized hash()."""

import random
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal

from faker import Faker

from generators.common.config import GeneratorConfig, stable_seed
from generators.common.return_model import ReturnModel


def daily_orders(config: GeneratorConfig, channel: str, day: int) -> Iterator[dict]:
    """Preserve the v1 random draw sequence. Only v1 has exact rounded return counts."""
    count = config.orders_per_day_per_channel
    rng = random.Random(stable_seed(config.seed, channel, day))
    model = ReturnModel(config, channel, day) if config.ml else None
    if model is None:
        hot = set(rng.sample(range(count), round(count * config.skew_top_seller_share)))
        returned = set(rng.sample(range(count), round(count * config.return_rate)))
    run_id = config.run_id
    start = datetime.combine(config.start_date, datetime.min.time(), UTC)
    day_start = start + timedelta(days=day)
    fake = Faker("en_US")
    for index in range(count):
        draw = model.draw(index) if model else None
        oid = f"{run_id}-{channel}-{day:03d}-{index:07d}"
        buyer = draw.customer if draw else index % max(1, count // 5)
        cid = f"{run_id}-{channel}-c{buyer:07d}"
        product = draw.product if draw else (0 if index in hot else rng.randint(1, 19))
        pid = f"{run_id}-{channel}-p{product:02d}"
        seller = f"{channel}-s{draw.seller if draw else product:02d}"
        fake.seed_instance(stable_seed(config.seed, cid))
        customer = {
            "customer_id": cid,
            "full_name": fake.name(),
            "email": f"{cid}@example.invalid",
            "country": "VN",
            "updated_ts": start.isoformat(),
        }
        ts = day_start + timedelta(seconds=draw.seconds if draw else rng.randrange(86400))
        qty = draw.qty if draw else rng.randint(1, 4)
        unit_price = draw.price if draw else Decimal(rng.randint(100, 20000)) / 100
        discount = draw.discount if draw else Decimal(0)
        currency = "USD"
        if channel == "lazada":
            currency = "VND"
            unit_price *= 25000  # Synthetic price scale, not an FX conversion rate.
            discount *= 25000
        amount = unit_price * qty - discount
        item = {
            "line_no": 1,
            "product_id": pid,
            "seller_id": seller,
            "qty": qty,
            "unit_price": f"{unit_price:.2f}",
            "discount": f"{discount:.2f}",
            "product": {
                "product_id": pid,
                "seller_id": seller,
                "title": f"Synthetic product {product}",
                "category": ["electronics", "home", "fashion"][product % 3],
                "brand": "DemoBrand",
                "updated_ts": start.isoformat(),
            },
        }
        returns = []
        delay = draw.delay if draw else (rng.randint(1, 14) if index in returned else None)
        if delay is not None:
            returns.append(
                {
                    "return_id": f"r-{oid}",
                    "return_line_no": 1,
                    "order_id": oid,
                    "line_no": 1,
                    "return_ts": (ts + timedelta(days=delay)).isoformat(),
                    "reason": "changed_mind",
                    "refund_amount": f"{amount:.2f}",
                }
            )
        yield {
            "order_id": oid,
            "customer_id": cid,
            "order_ts": ts.isoformat(),
            "updated_ts": (ts + timedelta(minutes=5)).isoformat(),
            "status": "paid",
            "currency": currency,
            "total_amount": f"{amount:.2f}",
            "shipping_country": "VN",
            "customer": customer,
            "items": [item],
            "returns": returns,
        }


def source_order(order: dict, channel: str, day: int, config: GeneratorConfig) -> dict:
    """Map canonical records to deliberate channel differences."""
    if channel == "amazon":
        if day < config.schema_drift_at_day:
            order["buyer_id"] = order.pop("customer_id")
        else:
            order["fulfillment_type"] = "FBA"
    elif channel == "shopee":
        for field in ("order_ts", "updated_ts"):
            order[field] = (
                datetime.fromisoformat(order[field])
                .astimezone(timezone(timedelta(hours=7)))
                .strftime("%Y/%m/%d %H:%M:%S%z")
            )
    elif channel == "lazada":
        for item in order["items"]:
            item["product"].pop("brand")
    return order
