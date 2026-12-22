"""Run only in the isolated M1A generator container."""

import json
import logging
import os
from pathlib import Path
from tempfile import TemporaryDirectory

from generators.batch.dataset import generate
from generators.common.config import read_config
from generators.common.storage import publish, s3_client, verify_remote
from generators.load.postgres import connect, load


def main() -> None:
    cfg = read_config(Path("generators/fixtures/ml.yaml"), days=int(os.environ["ML_DAYS"]))
    bucket = os.environ["S3_RAW_BUCKET"]
    s3 = s3_client()
    s3.create_bucket(Bucket=bucket)
    with TemporaryDirectory() as tmp, connect() as conn:
        for attempt in range(2):
            root = generate(cfg, Path(tmp) / str(attempt))
            manifest = publish(root, s3, bucket)
            assert verify_remote(root, s3, bucket) == manifest
            summary = load(root, conn)
            if attempt:
                assert all(row["changed"] == 0 for row in summary.values())
            logging.info(json.dumps({"run_id": cfg.run_id, "load": summary}))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
