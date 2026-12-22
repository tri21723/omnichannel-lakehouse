"""Fail closed on broken completed DP5 evidence, including before G1 queries GMS."""

import hashlib
import json
import re
from pathlib import Path

from lineage import model


def digest(obj, compact=True):
    opts = dict(ensure_ascii=False, separators=(",", ":"), allow_nan=False) if compact else {}
    return hashlib.sha256(json.dumps(obj, sort_keys=True, **opts).encode()).hexdigest()


def require(condition, what):
    if not condition:
        raise ValueError("DP5 lineage mismatch: " + what)


def verify_sources(runtime, pins, training=False):
    wanted = model.TRAIN_INPUTS if training else model.RISK_INPUTS
    require(set(pins["snapshots"]) == set(wanted), "input set")
    for layer in ("gold", "dp3"):
        pin = pins[layer]
        require(re.fullmatch("[a-f0-9]{64}", pin), "digest")
        archive = runtime / layer / "publication" / f"publication-{pin}.json"
        content = json.loads(archive.read_text())
        key = pins["dataset" if training else "run"]
        require(
            content["status"] == "completed"
            and digest(content, False) == pin
            and key in content["runs"],
            "source archive",
        )
        for table in wanted:
            if (layer == "dp3") == table.startswith(("feat_", "lbl_")):
                snap = content["tables"]["lh.gold." + table]["snapshot"]
                require(snap == pins["snapshots"][table] and snap > 0, table)


def publications(runtime: Path):
    root = runtime / "ml/scoring"
    records = {}
    for prefix, folder in [("", root), ("candidate_", root / "candidate")]:
        ledger = folder / "ledger.json"
        if not ledger.exists():
            require(not any(folder.glob("publication-*.json")), "missing ledger")
            continue
        state = json.loads(ledger.read_text())
        require(state["status"] == "completed" and state["runs"], "ledger")
        db = json.loads((runtime / "warehouse/export/ledger.json").read_text())
        for run, rec in sorted(state["runs"].items()):
            pins = rec["pins"]
            pid = digest(pins)
            require(
                rec["status"] == "completed"
                and pid == rec["publication_id"]
                and pins["run"] == run
                and rec["snapshot"] > 0,
                "publication",
            )
            require(json.loads((folder / f"publication-{pid}.json").read_text()) == rec, "archive")
            meta = db["runs"][run]
            require(
                digest(meta) == pins["dp4"]
                and meta["run_date"] == pins["day"]
                and meta["gold_publication_id"] == pins["gold"],
                "DP4",
            )
            verify_sources(runtime, pins)
            info = pins["model"]
            verify_sources(runtime, info["training"], True)
            require(
                info["version"].isdecimal() and re.fullmatch("[a-f0-9]{32}", info["run_id"]),
                "model",
            )
            records.setdefault(prefix, []).append(rec)
    return records
