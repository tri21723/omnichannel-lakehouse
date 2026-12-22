"""M0 protects DP4 isolation and the shared DP5 row contract without a JVM."""

import re
from pathlib import Path

from spark.lib.warehouse_jdbc import INSERT_ORDER, parse_ddl_statements

ROOT = Path(__file__).resolve().parents[2]
PG = ROOT / "sql/postgres/004_return_risk.sql"
ICEBERG = ROOT / "sql/iceberg/return_risk_contract.sql"


def prediction_columns(path: Path) -> dict[str, tuple[str, bool]]:
    body = path.read_text().split(".pred_order_return_risk (", 1)[1].split("\n)", 1)[0]
    result = {}
    types = {"TEXT": "STRING", "INTEGER": "INT", "TIMESTAMPTZ": "TIMESTAMP"}
    for line in body.splitlines():
        match = re.match(r"    ([a-z_0-9]+) ([A-Z]+(?:\(\d+, \d+\))?)", line)
        if match:
            name, dtype = match.groups()
            required = "NOT NULL" in line or "PRIMARY KEY" in line
            result[name] = (types.get(dtype, dtype.replace("NUMERIC", "DECIMAL")), required)
    return result


def test_prediction_schema_parity() -> None:
    columns = prediction_columns(PG)
    assert columns == prediction_columns(ICEBERG)
    assert columns["risk_score"] == ("DECIMAL(18, 4)", True)
    assert columns["expected_refund_amount"] == ("DECIMAL(18, 2)", True)
    assert columns["prediction_key"] == ("STRING", True)
    assert columns["order_ts"] == ("TIMESTAMP", True)
    assert columns["top_reason_3"] == ("STRING", False)
    assert not {"email", "full_name", "name_hash", "email_hash", "is_returned"} & columns.keys()


def test_risk_migration_is_opt_in() -> None:
    statements = parse_ddl_statements(PG)
    assert len(statements) == 6
    assert all(
        s.startswith(("CREATE TABLE IF NOT EXISTS", "CREATE INDEX IF NOT EXISTS"))
        for s in statements
    )
    assert len(INSERT_ORDER) == 8
    assert "pred_order_return_risk" not in " ".join(parse_ddl_statements())
