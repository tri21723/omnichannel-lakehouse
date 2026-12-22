"""Local file formats and immutable configuration."""

import hashlib
import json
import os
from pathlib import Path

HOME = Path(__file__).parent
PROTOCOL = json.loads((HOME / "contracts/protocol.json").read_text())


def root() -> Path:
    return Path(os.environ["RISK_REPORT_ROOT"])


def sha(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def save(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, sort_keys=True, indent=2, allow_nan=False) + "\n")
    tmp.replace(path)


def require(ok: bool, message: str) -> None:
    if not ok:
        raise ValueError(message)
