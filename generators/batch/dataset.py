"""Immutable local datasets, chunked JSONL and manifest reconciliation."""

import hashlib
import json
import random
import tempfile
from datetime import timedelta
from pathlib import Path

from generators.common.config import GeneratorConfig, canonical_json
from generators.common.orders import daily_orders, source_order, stable_seed


def fingerprint(path: Path) -> dict:
    digest = hashlib.sha256()
    rows = 0
    with path.open("rb") as stream:
        for line in stream:
            digest.update(line)
            rows += 1
    return {"sha256": digest.hexdigest(), "rows": rows, "bytes": path.stat().st_size}


def manifest_files(root: Path, manifest: dict) -> list[tuple[Path, dict]]:
    """Reject absolute/traversal paths before reading manifest-controlled files."""
    files = []
    seen = set()
    for channel in manifest["channels"].values():
        for entry in channel["files"]:
            relative = Path(entry["path"])
            if relative.is_absolute() or ".." in relative.parts:
                raise ValueError("Manifest path must be relative without traversal")
            path = root / relative
            if path.resolve().is_relative_to(root.resolve()) is False or path == root:
                raise ValueError("Manifest path escapes dataset directory")
            if entry["path"] in seen:
                raise ValueError("Duplicate manifest path")
            seen.add(entry["path"])
            files.append((path, entry))
    return files


def verify_ml_inventory(root: Path, config: GeneratorConfig, name: str, summary: dict) -> None:
    """Validate v2 ground truth independently of generation, one UTC partition at a time."""
    entries = iter(summary["files"])
    truth = {}
    count = config.orders_per_day_per_channel
    rows = count + round(count * config.dup_rate)
    run_id = config.run_id
    for day in range(config.days):
        date = (config.start_date + timedelta(days=day)).isoformat()
        orders: dict[str, dict] = {}
        for part, offset in enumerate(range(0, rows, config.rows_per_file)):
            entry = next(entries, {})
            key = f"{name}/dt={date}/run_id={run_id}/part-{part:05d}.jsonl"
            if entry.get("path") != key or entry["rows"] != min(
                config.rows_per_file, rows - offset
            ):
                raise ValueError("ML partition inventory mismatch")
            with (root / key).open() as stream:
                for line in stream:
                    order = json.loads(line)
                    if orders.setdefault(order["order_id"], order) != order:
                        raise ValueError("Conflicting ML duplicate")
        if len(orders) != count:
            raise ValueError("ML order count mismatch")
        truth[date] = {
            "orders": count,
            "order_items": sum(len(o["items"]) for o in orders.values()),
            "customers": len({o["customer"]["customer_id"] for o in orders.values()}),
            "products": len({i["product_id"] for o in orders.values() for i in o["items"]}),
            "returns": sum(len(o["returns"]) for o in orders.values()),
        }
    if (
        next(entries, None) is not None
        or summary.get("daily_truth") != truth
        or summary["return_orders"] != sum(day["returns"] for day in truth.values())
    ):
        raise ValueError("ML ground truth mismatch")


def verify_local(root: Path) -> dict:
    manifest = json.loads((root / "stream_manifest.json").read_text())
    config = GeneratorConfig.model_validate(manifest["config"])
    payload = config.contract_payload()
    if (
        manifest["contract"] != payload["contract"]
        or canonical_json(manifest["config"]) != canonical_json(payload["config"])
        or config.run_id != manifest["run_id"]
        or manifest["seed"] != config.seed
    ):
        raise ValueError("Manifest contract or run identity mismatch")
    listed = manifest_files(root, manifest)
    if {p.resolve() for p, _ in listed} != {p.resolve() for p in root.rglob("*.jsonl")}:
        raise ValueError("Manifest file inventory mismatch")
    for path, entry in listed:
        actual = fingerprint(path)
        if any(actual[key] != entry[key] for key in actual):
            raise ValueError(f"File reconciliation failed: {entry['path']}")
    if set(manifest["channels"]) != set(config.channels):
        raise ValueError("Manifest channel inventory mismatch")
    for name, channel in manifest["channels"].items():
        if config.ml:
            verify_ml_inventory(root, config, name, channel)
        if sum(f["rows"] for f in channel["files"]) != channel["rows"]:
            raise ValueError("Manifest channel row count mismatch")
        expected_unique = config.days * config.orders_per_day_per_channel
        expected_dup = config.days * round(config.orders_per_day_per_channel * config.dup_rate)
        if (channel["unique_orders"], channel["dup_rows"], channel["rows"]) != (
            expected_unique,
            expected_dup,
            expected_unique + expected_dup,
        ):
            raise ValueError("Manifest ground truth mismatch")
    return manifest


def generate(config: GeneratorConfig, output: Path) -> Path:
    output.mkdir(parents=True, exist_ok=True)
    final = output / config.run_id
    if final.exists():
        if verify_local(final)["run_id"] != config.run_id:
            raise ValueError("Existing dataset identity mismatch")
        return final
    with tempfile.TemporaryDirectory(prefix=".generating-", dir=output) as temp:
        root = Path(temp) / "dataset"
        root.mkdir()
        manifest = {
            **config.contract_payload(),
            "run_id": config.run_id,
            "seed": config.seed,
            # Logical time guarantees byte-identical artifacts on replay.
            "generated_at": f"{config.start_date.isoformat()}T00:00:00+00:00",
            "channels": {},
        }
        for channel in config.channels:
            summary = {
                "files": [],
                "rows": 0,
                "unique_orders": 0,
                "dup_rows": 0,
                "hot_seller_orders": 0,
                "return_orders": 0,
                "min_ts": None,
                "max_ts": None,
            }
            for day in range(config.days):
                customers: set[str] = set()
                products: set[str] = set()
                returns = 0
                count = config.orders_per_day_per_channel
                dup_rng = random.Random(stable_seed(config.seed, channel, day, "dup"))
                duplicates = set(dup_rng.sample(range(count), round(count * config.dup_rate)))
                partition = root / channel / f"dt={config.start_date + timedelta(days=day)}"
                partition = partition / f"run_id={config.run_id}"
                partition.mkdir(parents=True)
                part = 0
                written = 0
                stream = None
                try:
                    for index, order in enumerate(daily_orders(config, channel, day)):
                        ts = order["order_ts"]
                        summary["min_ts"] = min(summary["min_ts"] or ts, ts)
                        summary["max_ts"] = max(summary["max_ts"] or ts, ts)
                        summary["unique_orders"] += 1
                        summary["hot_seller_orders"] += int(
                            order["items"][0]["seller_id"] == f"{channel}-s00"
                        )
                        summary["return_orders"] += bool(order["returns"])
                        if config.ml:
                            customers.add(order["customer_id"])
                            products.add(order["items"][0]["product_id"])
                            returns += len(order["returns"])
                        payload = canonical_json(source_order(order, channel, day, config)) + "\n"
                        for _ in range(1 + (index in duplicates)):
                            if written % config.rows_per_file == 0:
                                if stream is not None:
                                    stream.close()
                                stream = (partition / f"part-{part:05d}.jsonl").open("w")
                                part += 1
                            stream.write(payload)
                            written += 1
                    summary["rows"] += written
                    summary["dup_rows"] += len(duplicates)
                    if config.ml:
                        date = (config.start_date + timedelta(days=day)).isoformat()
                        summary.setdefault("daily_truth", {})[date] = {
                            "orders": count,
                            "order_items": count,
                            "customers": len(customers),
                            "products": len(products),
                            "returns": returns,
                        }
                finally:
                    if stream is not None:
                        stream.close()
                for path in sorted(partition.glob("*.jsonl")):
                    summary["files"].append(
                        {"path": path.relative_to(root).as_posix(), **fingerprint(path)}
                    )
            manifest["channels"][channel] = summary
        (root / "stream_manifest.json").write_text(canonical_json(manifest) + "\n")
        verify_local(root)
        root.rename(final)
    return final
