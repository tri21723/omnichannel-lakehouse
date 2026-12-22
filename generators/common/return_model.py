"""Synthetic batch-v2-ml. Latent effects never enter the serialized order."""

import math
import random
from dataclasses import dataclass
from decimal import Decimal
from functools import lru_cache

from generators.common.config import GeneratorConfig, MLConfig, stable_seed


@dataclass(frozen=True)
class Draw:
    customer: int
    product: int
    seller: int
    seconds: int
    qty: int
    price: Decimal
    discount: Decimal
    delay: int | None


@lru_cache(maxsize=8)
def customer_history(seed: int, ml: MLConfig, days: int, count: int) -> tuple[tuple[int, ...], ...]:
    """Sample by last purchase within seven days, new, or older, in stable ID order."""
    rng = random.Random(seed)
    recent = ml.recent_customer_sampling_weight
    new = ml.new_customer_sampling_weight
    last: dict[int, int] = {}
    history = []
    for day in range(days):
        today = []
        for _ in range(count):
            pools = [[], [], []]
            for customer, previous in last.items():
                pools[0 if day - previous <= 7 else 2].append(customer)
            if len(last) < ml.customers_per_channel:
                pools[1].append(len(last))
            weights = [
                w if p else 0 for w, p in zip((recent, new, 1 - recent - new), pools, strict=False)
            ]
            customer = rng.choice(rng.choices(pools, weights=weights)[0])
            last[customer] = day
            today.append(customer)
        history.append(tuple(today))
    return tuple(history)


class ReturnModel:
    def __init__(self, config: GeneratorConfig, channel: str, day: int):
        ml = config.ml
        assert ml is not None
        self.ml = ml
        self.seed = stable_seed(config.seed, channel)
        self.customers = customer_history(
            stable_seed(self.seed, "customer"), ml, config.days, config.orders_per_day_per_channel
        )[day]
        self.hot_share = config.skew_top_seller_share
        self.context = 0.18 * math.sin(2 * math.pi * day / 28) + random.Random(
            stable_seed(self.seed, "channel")
        ).uniform(-0.2, 0.2)
        self.day = day

    def draw(self, index: int) -> Draw:
        ml = self.ml
        customer = self.customers[index]

        def stream(name: str) -> random.Random:
            return random.Random(stable_seed(self.seed, self.day, index, name))

        def effect(name: str, entity: int) -> float:
            return random.Random(stable_seed(self.seed, name, entity)).random()

        sku = stream("product")
        sellers = ml.sellers_per_channel
        seller = 0 if sellers == 1 or sku.random() < self.hot_share else sku.randrange(1, sellers)
        product = sku.randrange(seller, ml.products_per_channel, sellers)
        category = product % 3
        price_scale = stream("price").randint(50, 150)
        price = Decimal((140, 45, 65)[category] * price_scale) / 100
        qty = stream("qty").randint(1, 4)
        discount_rng = stream("discount")
        pct = (
            discount_rng.choice([5, 10, 20])
            if discount_rng.random() < ml.discount_probability
            else 0
        )
        discount = (price * qty * pct / 100).quantize(Decimal("0.01"))
        defective = effect("defect", product) < ml.defect_product_share
        frequent = effect("behavior", customer) < ml.high_risk_customer_share
        target = ml.target_return_rate
        logit = (
            math.log(target / (1 - target))
            - 0.96
            + (-0.35, 0, 1.05)[category]
            + 1.7 * defective
            + 1.25 * frequent
            + 0.65 * (frequent and qty >= 3)
            + 0.6 * (effect("seller", seller) - 0.5)
            + 0.32 * (qty - 2.5)
            + 0.006 * (price_scale - 100)
            + 0.025 * pct
            + self.context
            + stream("noise").gauss(0, 0.45)
        )
        delay = None
        if stream("return").random() < 1 / (1 + math.exp(-logit)):
            delay = stream("delay").randint(ml.return_delay.min_days, ml.return_delay.max_days)
        return Draw(
            customer, product, seller, stream("time").randrange(86400), qty, price, discount, delay
        )
