"""Use a unique disposable alias for an actual rollback without touching candidate or champion."""

import logging
import os
import uuid

from mlflow import MlflowClient

from ml.common import require
from ml.registry import point_candidate


class ReadbackFault(Exception):
    pass


def probe():
    client = MlflowClient()
    name = os.environ["RISK_MODEL_NAME"]
    aliases = client.get_registered_model(name).aliases
    version = aliases["candidate"]
    probe_alias = "rollback_probe_" + uuid.uuid4().hex

    def fail():
        entry = client.get_model_version_by_alias(name, probe_alias)
        require(str(entry.version) == version, "Probe alias missing")
        raise ReadbackFault()

    try:
        point_candidate(client, name, version, fail, alias=probe_alias)
    except ReadbackFault:
        require(client.get_registered_model(name).aliases == aliases, "Failed to roll back aliases")
        logging.info("registry_rollback_verified")
        return
    raise ValueError("Readback fault was not exercised")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    probe()
