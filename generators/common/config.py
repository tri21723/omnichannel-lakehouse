"""Validated configuration and stable dataset identity."""

import hashlib
import json
from datetime import date
from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

Channel = Literal["walmart", "amazon", "tiktok_shop", "shopee", "lazada"]
CONTRACT_VERSION = "batch-v1"
ML_CONTRACT = "batch-v2-ml"


def stable_seed(*parts: object) -> int:
    return int.from_bytes(hashlib.sha256(repr(parts).encode()).digest()[:8], "big")


class ReturnDelay(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    min_days: int = Field(ge=1, le=14)
    max_days: int = Field(ge=1, le=14)


class MLConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    customers_per_channel: int = Field(gt=0, le=1_000_000)
    products_per_channel: int = Field(gt=0, le=100_000)
    sellers_per_channel: int = Field(gt=0)
    recent_customer_sampling_weight: float = Field(gt=0, lt=1)
    new_customer_sampling_weight: float = Field(gt=0, lt=1)
    target_return_rate: float = Field(gt=0, lt=1)
    defect_product_share: float = Field(ge=0, le=1)
    high_risk_customer_share: float = Field(ge=0, le=1)
    discount_probability: float = Field(ge=0, le=1)
    return_delay: ReturnDelay

    @model_validator(mode="after")
    def validate_pools(self) -> "MLConfig":
        if self.recent_customer_sampling_weight + self.new_customer_sampling_weight >= 1:
            raise ValueError("Reserve positive weight for older customers")
        if self.sellers_per_channel > self.products_per_channel:
            raise ValueError("More sellers than products")
        if self.return_delay.min_days > self.return_delay.max_days:
            raise ValueError("Invalid return delay")
        return self


class GeneratorConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, validate_default=True)

    seed: int = Field(default=42, ge=0)
    start_date: date = date(2026, 1, 1)
    days: int = Field(default=3, ge=1, le=366)
    orders_per_day_per_channel: int = Field(default=1000, ge=1, le=1_000_000)
    channels: tuple[Channel, ...] = ("walmart", "amazon", "tiktok_shop", "shopee", "lazada")
    dup_rate: float = Field(default=0.04, ge=0, le=1)
    skew_top_seller_share: float = Field(default=0.5, ge=0, le=1)
    schema_drift_at_day: int = Field(default=2, ge=0)
    return_rate: float = Field(default=0.1, ge=0, le=1)
    rows_per_file: int = Field(default=10_000, ge=1, le=100_000)
    # Reserved for Phase 7 streaming; batch must not mislabel them as implemented.
    late_rate: float = Field(default=0.05, ge=0, le=1)
    late_max_minutes: int = Field(default=60, ge=1)
    burst_multiplier: int = Field(default=50, ge=1)
    return_model: Literal["uniform", "correlated"] = "uniform"
    ml: MLConfig | None = None

    @model_validator(mode="after")
    def validate_mode(self) -> "GeneratorConfig":
        if (self.ml is not None) != (self.return_model == "correlated"):
            raise ValueError("Only correlated mode requires ml settings")
        return self

    @field_validator("channels")
    @classmethod
    def validate_channels(cls, value: tuple[Channel, ...]) -> tuple[Channel, ...]:
        if not value or len(set(value)) != len(value):
            raise ValueError("channels must be nonempty and unique")
        return tuple(sorted(value))

    def contract_payload(self) -> dict:
        if self.ml is None:
            fields = self.model_dump(mode="json", exclude={"return_model", "ml"})
            return {"contract": CONTRACT_VERSION, "config": fields}
        return {"contract": ML_CONTRACT, "config": self.model_dump(mode="json")}

    @property
    def run_id(self) -> str:
        return hashlib.sha256(canonical_json(self.contract_payload()).encode()).hexdigest()[:20]


def canonical_json(value: object) -> str:
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"))


def read_config(path: Path, **overrides: object) -> GeneratorConfig:
    content = yaml.safe_load(path.read_text())
    if not isinstance(content, dict):
        raise ValueError("Generator config must be a YAML mapping")
    content.update({key: value for key, value in overrides.items() if value is not None})
    return GeneratorConfig.model_validate(content)
