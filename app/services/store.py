import hashlib
import json
import os
from contextlib import closing, contextmanager
from pathlib import Path

import psycopg2
from fastapi import HTTPException
from psycopg2.extras import RealDictCursor

CACHE = Path(os.environ["RISK_CACHE"])
SCOPE = os.environ["RISK_SCOPE"]
PREFIX = {"candidate": "candidate_", "active": ""}[SCOPE]


def digest(value) -> str:
    return hashlib.sha256(
        json.dumps(
            value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
        ).encode()
    ).hexdigest()


@contextmanager
def transaction():
    with closing(
        psycopg2.connect(
            connect_timeout=3,
            options="-c timezone=UTC -c search_path=pg_catalog,warehouse",
            cursor_factory=RealDictCursor,
        )
    ) as conn:
        conn.set_session(readonly=True, isolation_level="REPEATABLE READ")
        with conn, conn.cursor() as cur:
            yield cur


def rows(cur, sql, *args):
    cur.execute(sql, args)
    return cur.fetchall()


def runs(cur):
    return rows(cur, "select ledger from export_state")[0]["ledger"]["runs"]


def context(cur, run, required=True):
    meta = runs(cur).get(run)
    if not meta:
        raise HTTPException(404, "Unknown dataset")
    exists = rows(
        cur, "select to_regclass(%s) as name", "warehouse." + PREFIX + "risk_export_state"
    )[0]["name"]
    state = (
        rows(cur, f"select ledger from {PREFIX}risk_export_state where _dataset_run_id=%s", run)
        if exists
        else []
    )
    rec = state[0]["ledger"] if state else None
    if rec:
        pins = rec["pins"]
        if (
            rec["status"] != "completed"
            or pins["run"] != run
            or pins["dp4"] != digest(meta)
            or pins["day"] != meta["run_date"]
            or digest(pins) != rec["publication_id"]
        ):
            rec = None
    if required and not rec:
        raise HTTPException(409, "Risk publication unavailable for this export")
    return meta, rec
