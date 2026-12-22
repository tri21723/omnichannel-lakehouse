"""Read-only publication comparison through the two Trino connectors."""

import argparse
import json
import re
from datetime import date
from pathlib import Path

from trino_client import run


def main() -> None:
    parser = argparse.ArgumentParser()
    for name in ("url", "run-id", "day", "version"):
        parser.add_argument("--" + name, required=True)
    parser.add_argument("--active", action="store_true")
    args = parser.parse_args()
    day = date.fromisoformat(args.day)
    if not re.fullmatch("[a-f0-9]{20}", args.run_id) or not args.version.isdecimal():
        parser.error("Invalid run or version")
    ddl = Path(__file__).resolve().parents[2] / "sql/iceberg/return_risk_contract.sql"
    columns = re.findall(r"^    ([a-z_0-9]+) ", ddl.read_text(), re.M)
    fields = ", ".join(columns)
    if "_record_hash" not in columns:
        raise ValueError("Missing prediction contract")
    prefix = "" if args.active else "candidate_"
    pred = prefix + "pred_order_return_risk"
    scope = f"_dataset_run_id='{args.run_id}'"
    sql = f"""
    WITH history AS (
      SELECT {fields} FROM iceberg.gold.{pred}
      WHERE {scope} AND scoring_as_of_date=DATE '{day}' AND _model_version='{args.version}'
    ), serving AS (
      SELECT {fields} FROM postgresql.warehouse.{pred} WHERE {scope}
    ), delta AS (
      (SELECT * FROM history EXCEPT ALL SELECT * FROM serving)
      UNION ALL
      (SELECT * FROM serving EXCEPT ALL SELECT * FROM history)
    ), queue AS (
      SELECT p.* FROM serving p JOIN postgresql.warehouse.{prefix}risk_export_state s
      ON p._dataset_run_id=s._dataset_run_id AND p._scoring_publication_id=s._scoring_publication_id
      WHERE p.operational_state='OPEN'
    )
    SELECT count(*), count(DISTINCT prediction_key), count_if(operational_state='OPEN'),
      count_if(operational_state='RETURNED' AND NOT is_mature),
      (SELECT count(*) FROM delta), (SELECT count(*) FROM queue),
      (SELECT count(*) FROM queue q WHERE is_mature OR EXISTS (
         SELECT 1 FROM postgresql.warehouse.fact_returns r
         WHERE q.order_key=r.order_key AND q._dataset_run_id=r._dataset_run_id
           AND r.return_ts<DATE '{day}' + INTERVAL '1' DAY))
    FROM serving
    """
    count, keys, opened, early, delta, queued, invalid = run(sql, args.url).rows[0]
    if not count or keys != count or delta or opened != queued or invalid:
        raise ValueError("Cross-catalog or OPEN queue mismatch")
    print(json.dumps(dict(rows=count, open=queued, early_returns=early, differences=delta)))


if __name__ == "__main__":
    main()
