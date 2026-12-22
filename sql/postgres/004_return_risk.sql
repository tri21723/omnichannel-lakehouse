-- Apply as spark_writer in one transaction after 003. Keep DP4's delete order independent.
CREATE TABLE IF NOT EXISTS warehouse.risk_export_state (
    _dataset_run_id TEXT PRIMARY KEY,
    _scoring_publication_id TEXT NOT NULL,
    scoring_as_of_date DATE NOT NULL,
    _gold_publication_id TEXT NOT NULL,
    _dp3_publication_id TEXT NOT NULL,
    _model_name TEXT NOT NULL,
    _model_version TEXT NOT NULL,
    _mlflow_run_id TEXT NOT NULL,
    prediction_snapshot BIGINT NOT NULL,
    artifact_sha256 TEXT NOT NULL CHECK (artifact_sha256 ~ '^[0-9a-f]{64}$'),
    ledger JSONB NOT NULL CHECK (jsonb_typeof(ledger) = 'object'),
    UNIQUE (_dataset_run_id, _scoring_publication_id, scoring_as_of_date)
);

CREATE TABLE IF NOT EXISTS warehouse.pred_order_return_risk (
    prediction_key TEXT PRIMARY KEY,
    _dataset_run_id TEXT NOT NULL,
    _scoring_publication_id TEXT NOT NULL,
    scoring_as_of_date DATE NOT NULL,
    feature_as_of_date DATE NOT NULL,
    order_key TEXT NOT NULL,
    channel_key TEXT NOT NULL,
    customer_key TEXT NOT NULL,
    channel TEXT NOT NULL,
    order_id TEXT NOT NULL,
    order_ts TIMESTAMPTZ NOT NULL,
    order_date_key INTEGER NOT NULL,
    horizon_days INTEGER NOT NULL CHECK (horizon_days = 14),
    is_mature BOOLEAN NOT NULL,
    operational_state TEXT NOT NULL,
    currency TEXT NOT NULL CHECK (currency IN ('USD', 'VND')),
    net_amount NUMERIC(18, 2) NOT NULL CHECK (net_amount BETWEEN 0 AND 9999999999999999.99),
    risk_score NUMERIC(18, 4) NOT NULL CHECK (risk_score BETWEEN 0 AND 1),
    risk_tier TEXT NOT NULL CHECK (risk_tier IN ('low', 'medium', 'high')),
    expected_refund_amount NUMERIC(18, 2) NOT NULL,
    top_reason_1 TEXT,
    top_reason_2 TEXT,
    top_reason_3 TEXT,
    recommended_action TEXT,
    _model_name TEXT NOT NULL,
    _model_version TEXT NOT NULL,
    _mlflow_run_id TEXT NOT NULL,
    _gold_publication_id TEXT NOT NULL,
    _dp3_publication_id TEXT NOT NULL,
    _feature_policy_version TEXT NOT NULL,
    _decision_policy_version TEXT NOT NULL,
    _feature_hash TEXT NOT NULL,
    _record_hash TEXT NOT NULL,
    _policy_version TEXT NOT NULL,
    UNIQUE (_dataset_run_id, channel, order_id),
    CHECK (operational_state IN ('OPEN', 'RETURNED', 'CLOSED_NO_RETURN', 'CANCELLED', 'DELETED')),
    CHECK (operational_state <> 'OPEN' OR NOT is_mature),
    CHECK (operational_state <> 'CLOSED_NO_RETURN' OR is_mature),
    CHECK (expected_refund_amount BETWEEN 0 AND net_amount),
    CHECK (feature_as_of_date = (order_ts AT TIME ZONE 'UTC')::DATE - 1),
    CHECK (feature_as_of_date < scoring_as_of_date),
    CHECK (is_mature = (feature_as_of_date + 1 + horizon_days <= scoring_as_of_date)),
    FOREIGN KEY (_dataset_run_id, _scoring_publication_id, scoring_as_of_date)
    REFERENCES warehouse.risk_export_state (
        _dataset_run_id, _scoring_publication_id, scoring_as_of_date
    )
);

CREATE INDEX IF NOT EXISTS risk_queue_idx
ON warehouse.pred_order_return_risk (_dataset_run_id, risk_tier, risk_score DESC, order_key)
WHERE operational_state = 'OPEN';

CREATE TABLE IF NOT EXISTS warehouse.risk_order_features (
    prediction_key TEXT PRIMARY KEY REFERENCES warehouse.pred_order_return_risk (prediction_key),
    features JSONB NOT NULL CHECK (jsonb_typeof(features) = 'object'),
    contributions JSONB NOT NULL CHECK (jsonb_typeof(contributions) = 'object')
);

CREATE TABLE IF NOT EXISTS warehouse.risk_customer_latest (
    _dataset_run_id TEXT NOT NULL,
    _scoring_publication_id TEXT NOT NULL,
    as_of_date DATE NOT NULL,
    channel TEXT NOT NULL,
    customer_id TEXT NOT NULL,
    _feature_policy_version TEXT NOT NULL,
    _feature_hash TEXT NOT NULL,
    features JSONB NOT NULL CHECK (jsonb_typeof(features) = 'object'),
    PRIMARY KEY (_dataset_run_id, channel, customer_id),
    FOREIGN KEY (_dataset_run_id, _scoring_publication_id, as_of_date)
    REFERENCES warehouse.risk_export_state (
        _dataset_run_id, _scoring_publication_id, scoring_as_of_date
    )
);

CREATE TABLE IF NOT EXISTS warehouse.risk_product_latest (
    _dataset_run_id TEXT NOT NULL,
    _scoring_publication_id TEXT NOT NULL,
    as_of_date DATE NOT NULL,
    channel TEXT NOT NULL,
    product_id TEXT NOT NULL,
    _feature_policy_version TEXT NOT NULL,
    _feature_hash TEXT NOT NULL,
    features JSONB NOT NULL CHECK (jsonb_typeof(features) = 'object'),
    PRIMARY KEY (_dataset_run_id, channel, product_id),
    FOREIGN KEY (_dataset_run_id, _scoring_publication_id, as_of_date)
    REFERENCES warehouse.risk_export_state (
        _dataset_run_id, _scoring_publication_id, scoring_as_of_date
    )
);
