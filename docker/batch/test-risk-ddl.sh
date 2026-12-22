#!/bin/sh
# Isolated PGDATA, no network, host ports, project credentials or persistent volumes.
set -eu
image=$(sed -n 's/^POSTGRES_IMAGE=//p' .env.example | tr -d '\r')
test -s sql/postgres/003_warehouse.sql
test -s sql/postgres/004_return_risk.sql
{
    cat <<'SQL'
CREATE ROLE spark_writer;
CREATE ROLE trino_ro;
CREATE SCHEMA warehouse AUTHORIZATION spark_writer;
GRANT USAGE ON SCHEMA warehouse TO trino_ro;
ALTER DEFAULT PRIVILEGES FOR ROLE spark_writer IN SCHEMA warehouse
    GRANT SELECT ON TABLES TO trino_ro;
SET ROLE spark_writer;
SQL
    cat sql/postgres/003_warehouse.sql
    echo 'BEGIN;'
    cat sql/postgres/004_return_risk.sql
    echo 'ROLLBACK;'
    echo "INSERT INTO warehouse.export_state VALUES (true, '{\"old\":1}');"
    for pass in 1 2; do
        echo 'BEGIN;'
        cat sql/postgres/004_return_risk.sql
        echo 'COMMIT;'
        if [ "$pass" = 1 ]; then
            cat <<'SQL'
INSERT INTO warehouse.risk_export_state VALUES
('run', 'pub', '2026-04-30', 'gold', 'dp3', 'model', '1', 'ml', 9, repeat('a',64), '{}');
INSERT INTO warehouse.pred_order_return_risk VALUES
('p', 'run', 'pub', '2026-04-30', '2026-04-16', 'o', 'ch', 'cu', 'amazon', 'ord',
 '2026-04-17 00:00:00+00', 20260417, 14, false, 'OPEN', 'USD', 10, 0.3, 'medium', 3,
 NULL, NULL, NULL, NULL, 'model', '1', 'ml', 'gold', 'dp3', 'f', 'd', 'fh', 'rh', 'v1');
INSERT INTO warehouse.risk_order_features VALUES ('p', '{}', '{}');
SQL
        fi
    done
    cat <<'SQL'
DO $$
DECLARE expr text;
BEGIN
    IF (SELECT ledger FROM warehouse.export_state) IS DISTINCT FROM '{"old":1}'::jsonb
       OR (SELECT count(*) FROM warehouse.risk_order_features) <> 1 THEN
        RAISE EXCEPTION 'migration changed existing data';
    END IF;
    FOREACH expr IN ARRAY ARRAY['risk_score=1.1', 'expected_refund_amount=-1',
        'is_mature=true', 'feature_as_of_date=feature_as_of_date - 1'] LOOP
        BEGIN
            EXECUTE 'UPDATE warehouse.pred_order_return_risk SET ' || expr;
            RAISE EXCEPTION 'invalid row accepted: %', expr;
        EXCEPTION WHEN check_violation THEN NULL;
        END;
    END LOOP;
    BEGIN
        UPDATE warehouse.pred_order_return_risk SET _scoring_publication_id='other';
        RAISE EXCEPTION 'cross publication accepted';
    EXCEPTION WHEN foreign_key_violation THEN NULL;
    END;
END $$;
RESET ROLE;
SET ROLE trino_ro;
SELECT prediction_key FROM warehouse.pred_order_return_risk;
SQL
} | docker run --rm -i --network none --user postgres \
    --tmpfs /var/lib/postgresql/data:rw,mode=1777 "$image" sh -ec '
    export PGDATA=/var/lib/postgresql/data/m0
    initdb -A trust >/dev/null
    pg_ctl -o "-c listen_addresses= -k /tmp" -l /tmp/server.log -w start
    psql -X -q -h /tmp -v ON_ERROR_STOP=1 -d postgres
    pg_ctl -w stop
'
