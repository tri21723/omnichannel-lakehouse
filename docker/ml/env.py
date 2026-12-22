"""Fill missing ML settings from the example, preserving existing credentials."""

import os
import secrets
from pathlib import Path


def settings(text: str) -> dict:
    return dict(
        line.split("=", 1) for line in text.splitlines() if "=" in line and not line.startswith("#")
    )


def initialize(path: Path, example: Path) -> None:
    text = path.read_text()
    values = settings(text)
    defaults = settings(example.read_text())
    for k, v in defaults.items():
        if not k.startswith(("MLFLOW_", "RISK_")) or values.get(k):
            continue
        if k == "MLFLOW_S3_SECRET_KEY":
            v = secrets.token_hex(32)
        if not v:
            raise ValueError(f"Missing {k}, run make env first")
        if k in values:
            text = (
                "\n".join(k + "=" + v if line == k + "=" else line for line in text.splitlines())
                + "\n"
            )
        else:
            text = text.rstrip("\n") + "\n" + k + "=" + v + "\n"
    path.write_text(text)
    os.chmod(path, 0o600)


if __name__ == "__main__":
    initialize(Path(".env"), Path(".env.example"))
