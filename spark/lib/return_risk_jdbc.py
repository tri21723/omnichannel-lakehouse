"""One JDBC transaction for a DP4-aligned, isolated candidate export."""

import json
import re
from contextlib import contextmanager
from pathlib import Path

from spark.lib.bronze_jdbc import rollback_close
from spark.lib.return_risk import (
    CUSTOMER,
    FEATURES,
    PRED,
    PRODUCT,
    PUB,
    RUN,
    STATE,
    canonical,
    check,
    digest,
    normalize,
    reconcile,
)
from spark.lib.risk_release import PREFIX as TARGET
from spark.lib.warehouse_jdbc import parse_ddl_statements, writer_connection

SQL = Path(__file__).resolve().parents[2] / "sql" / "postgres" / "004_return_risk.sql"

PREFIX = "warehouse." + TARGET


@contextmanager
def transaction(spark, *, readonly=False):
    conn = writer_connection(spark, read_only=readonly)
    try:
        yield conn
        conn.commit()
    except Exception:
        rollback_close(conn)
        raise
    else:
        conn.close()


def execute(conn, sql, *params, read=False):
    ps = conn.prepareStatement(sql)
    try:
        for i, value in enumerate(params, 1):
            ps.setString(i, value)
        if not read:
            return ps.executeUpdate()
        rs = ps.executeQuery()
        try:
            return rs.getString(1) if rs.next() else None
        finally:
            rs.close()
    finally:
        ps.close()


def migration(conn, *, verify=False):
    for sql in parse_ddl_statements(SQL):
        sql = sql.replace("warehouse.", PREFIX).replace("risk_queue_idx", TARGET + "risk_queue_idx")
        if not verify:
            execute(conn, sql)
        if not sql.startswith("CREATE TABLE"):
            continue
        name = sql.split()[5]
        fields = re.findall(r"^    ([a-z_0-9]+) ([A-Z]+(?:\([0-9, ]+\))?)(.*)$", sql, re.M)
        expected = [
            [
                k,
                t.lower().replace(" ", "").replace("timestamptz", "timestampwithtimezone"),
                ("NOT NULL" in tail or "PRIMARY KEY" in tail),
            ]
            for k, t, tail in fields
        ]
        actual = execute(
            conn,
            """SELECT json_agg(json_build_array(attname,
            replace(format_type(atttypid,atttypmod),' ',''),attnotnull) ORDER BY attnum)::text
            FROM pg_attribute WHERE attrelid=?::regclass AND attnum>0 AND NOT attisdropped""",
            name,
            read=True,
        )
        check(actual and json.loads(actual) == expected, f"Column contract mismatch: {name}")
        ok = execute(
            conn,
            """SELECT (has_table_privilege('trino_ro',?,'SELECT')
            AND NOT has_table_privilege('trino_ro',?,'INSERT,UPDATE,DELETE')
            AND EXISTS (SELECT FROM pg_constraint WHERE conrelid=?::regclass AND contype='p')
            AND (SELECT count(*) FROM pg_constraint WHERE conrelid=?::regclass
                AND contype='f' AND convalidated)=?::int)::text""",
            name,
            name,
            name,
            name,
            str(sql.count("REFERENCES")),
            read=True,
        )
        check(ok == "true", f"Unexpected privileges or keys for {name}")


def dp4_pin(conn, pins, lock=False):
    sql = "SELECT ledger::text FROM warehouse.export_state WHERE singleton = true"
    data = execute(conn, sql + (" FOR UPDATE" if lock else ""), read=True)
    check(
        data and digest(json.loads(data)["runs"].get(pins["run"])) == pins["dp4"],
        "DP4 changed during scoring",
    )


def state(conn, run):
    value = execute(
        conn, f"SELECT to_jsonb(s)::text FROM {PREFIX}{STATE} s WHERE {RUN}=?", run, read=True
    )
    return json.loads(value) if value else None


def state_row(record):
    pins = record["pins"]
    model = pins["model"]
    return {
        RUN: pins["run"],
        PUB: record["publication_id"],
        "scoring_as_of_date": pins["day"],
        "_gold_publication_id": pins["gold"],
        "_dp3_publication_id": pins["dp3"],
        "_model_name": model["name"],
        "_model_version": model["version"],
        "_mlflow_run_id": model["run_id"],
        "prediction_snapshot": record["snapshot"],
        "artifact_sha256": model["sha256"],
        "ledger": record,
    }


def insert(conn, table, rows):
    name = PREFIX + table
    for i in range(0, len(rows), 500):
        execute(
            conn,
            f"INSERT INTO {name} SELECT * FROM jsonb_populate_recordset(" f"NULL::{name},?::jsonb)",
            canonical(rows[i : i + 500]),
        )


def verify_db(conn, record):
    pins = record["pins"]
    run = pins["run"]
    dp4_pin(conn, pins)
    check(state(conn, run) == state_row(record), "Warehouse publication state mismatch")
    data = {}
    for table in (PRED, FEATURES, CUSTOMER, PRODUCT):
        sql = f"SELECT json_agg(t)::text FROM {PREFIX}{table} t "
        if table == FEATURES:
            sql += f"JOIN {PREFIX}{PRED} p USING(prediction_key) WHERE p.{RUN}=?"
        else:
            sql += f"WHERE t.{RUN}=?"
        data[table] = json.loads(execute(conn, sql, run, read=True) or "[]")
    data[PRED] = [normalize(r) for r in data[PRED]]
    check(reconcile(data, pins) == record["evidence"], "DP5 readback mismatch")
    mismatch = execute(
        conn,
        f"""SELECT count(*) FROM {PREFIX}{PRED} p
        LEFT JOIN warehouse.fact_orders o USING ({RUN},order_key,order_id,channel,customer_key,
            channel_key,order_date_key,currency,net_amount,order_ts)
        WHERE p.{RUN}=? AND (o.order_key IS NULL OR p.operational_state <>
          CASE WHEN o.is_deleted THEN 'DELETED'
               WHEN upper(o.status) IN ('CANCELLED','CANCELED') THEN 'CANCELLED'
               WHEN EXISTS (SELECT FROM warehouse.fact_returns r
                 WHERE r.order_key=o.order_key AND r.{RUN}=o.{RUN}
                 AND r.return_ts>=o.order_ts AND r.return_ts<=o.order_ts+interval '14 days'
                 AND r.return_ts < (p.scoring_as_of_date+1)::timestamp) THEN 'RETURNED'
               WHEN p.is_mature THEN 'CLOSED_NO_RETURN' ELSE 'OPEN' END)""",
        run,
        read=True,
    )
    check(mismatch == "0", "Order reference or observed state mismatch")


def publish(spark, record, payload, fault, *, verify_only=False):
    pins = record["pins"]
    run = pins["run"]
    with transaction(spark, readonly=verify_only) as conn:
        dp4_pin(conn, pins, lock=not verify_only)
        prior = state(conn, run)
        if prior and prior[PUB] == record["publication_id"]:
            verify_db(conn, record)
            return False
        check(not verify_only, "No matching risk publication in PostgreSQL")
        if prior:
            check(prior["scoring_as_of_date"] <= pins["day"], "Refusing stale risk export")
        execute(
            conn,
            f"DELETE FROM {PREFIX}{FEATURES} f USING {PREFIX}{PRED} p "
            f"WHERE p.prediction_key=f.prediction_key AND p.{RUN}=?",
            run,
        )
        for table in (PRED, CUSTOMER, PRODUCT, STATE):
            execute(conn, f"DELETE FROM {PREFIX}{table} WHERE {RUN}=?", run)
        insert(conn, STATE, [state_row(record)])
        for table in (PRED, FEATURES, CUSTOMER, PRODUCT):
            insert(conn, table, payload[table])
        verify_db(conn, record)
        fault("before_warehouse_commit")
    fault("warehouse_committed")
    return True
