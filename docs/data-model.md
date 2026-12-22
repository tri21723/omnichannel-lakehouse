# Data model v1

Channels: walmart, amazon, tiktok_shop, shopee, lazada.
IDs are strings, timestamps are UTC, amounts use decimal (never float).
Keep original currency; FX conversion remains deferred. See ADR-0003.

| Silver entity | Natural key | Important fields |
| --- | --- | --- |
| orders | channel, order_id | customer_id, order_ts, updated_ts, status, currency, total_amount, is_deleted |
| order_items | channel, order_id, line_no | product_id, seller_id, qty, unit_price, discount |
| customers | channel, customer_id | name_hash, email_hash, country, first_order_ts |
| products | channel, product_id | title, category, brand, seller_id |
| sellers (deferred) | channel, seller_id | no standalone source profile |
| returns | channel, return_id, return_line_no | order_id, line_no, return_ts, reason, refund_amount |

All joins include channel. Order item line_no is local to an order. Return line
numbers distinguish multiple items in one return. Cross-channel identity resolution
is outside this version. Synthetic PII is hashed at Silver; raw data stays restricted.

Bronze preserves payload and source schema with `_raw`, `_ingest_ts`, `_source_file`,
`_channel`, `_batch_id`. JDBC provenance needs a source-table identifier.
Bronze keeps intentional source duplicates; replaying a batch must not append it again.
Invalid records go to `silver.quarantine_*` with `_error_reason` and provenance.
Silver dedup uses updated_ts and canonical normalized SHA-256 as defined in ADR-0008. CDC ordering must use source position, not ingestion time.

Gold dimensions: dim_date, dim_channel, dim_customer, dim_product, dim_seller.
Gold facts: fact_orders (one row per channel/order), fact_order_items (per order line),
fact_returns (per return line). Surrogate keys use deterministic 64-char SHA-256 hex strings
(and integer YYYYMMDD for date_key). See ADR-0009 and sql/iceberg/gold_contract.sql.
Features: feat_customer_daily and feat_product_daily keyed by channel/entity/as_of_date.
Labels: lbl_order_return keyed by channel/order/observation horizon, with maturity flag.

Warehouse export covers [run_date - 29 days, run_date + 1 day) in UTC. It must publish
atomically and remove rows outside that interval. Re-running the same logical date
must preserve the same business result for the same source snapshot.

## Implemented OLTP contract (Phase 1)

`sql/postgres/001_walmart.sql` creates customers, products, orders, order_items and
returns. Walmart IDs are source-local primary keys; channel is added at ingestion.
Only orders is published to CDC initially. Sellers remain embedded seller_id values;
a standalone OLTP seller table is deferred until generator requirements justify it.
Five Silver entity tables, eight Gold star-schema tables, and three DP3 feature/label tables are implemented.

## Implemented generator payload (batch-v1)

Orders embed `customer`, `items[].product` and `returns[]`; each order has one line
in this version. Walmart load splits these into the existing five OLTP tables.
Amounts are strings with two decimal places in JSONL, NUMERIC(18,2) in PostgreSQL.
Amazon drift, Shopee timestamps and Lazada optional fields differ by channel.
See [generator contracts](generators.md) and ADR-0005 for dataset boundaries.

Phase 4A physical Bronze contract and source separation: see [Bronze contract](bronze-contract.md)
and [ADR-0007](adr/0007-bronze-ingestion.md).

## Implemented Silver contract (Phase 4B)

All five entities use channel-scoped keys; orders retain nullable fulfillment_type.
Customers contain name_hash/email_hash and _pii_key_version, never clear full_name/email.
All entity fields, audit types and partitions are in
[physical DDL](../sql/iceberg/silver_contract.sql). Audit identifies dataset, logical
date, channel, source table/snapshot/batch, pinned input, source record fingerprint,
child ordinal/parent, policy and normalized record hash.

The five private _contrib_* tables preserve active per-slice candidates; five
quarantine_* tables preserve rejected occurrence references with sorted reason codes.
Neither stores raw PII. Profile versions use source updated_ts; items/returns inherit
order updated_ts. Customer first_order_ts is the global minimum of active valid orders.
See [ADR-0008](adr/0008-silver-contract.md) for correction/replay/PII policies and
[Gold handoff](gold-handoff.md) for consistent snapshot consumption.

## Implemented Gold contract (Phase 4C)

Eight Iceberg tables in `lh.gold`: five dimensions (`dim_date`, `dim_channel`, `dim_customer`,
`dim_product`, `dim_seller`) and three facts (`fact_orders`, `fact_order_items`, `fact_returns`).
Surrogate keys are deterministic 64-char lowercase SHA-256 hex strings scoped by `_dataset_run_id`
and `channel`, ensuring multi-dataset isolation without cross-run collisions. `date_key` is an
integer `YYYYMMDD` in UTC covering all order, customer first order, and return dates.

`dim_seller` is an ID-only dimension derived from valid product and order item sellers, with no
invented attributes. `dim_customer` preserves HMAC-SHA256 privacy hashes (`name_hash`, `email_hash`).
All money amounts are `DECIMAL(18,2)` grouped by `(channel, currency)` with no cross-currency conversion.
Orders and returns are modeled as separate fact tables to prevent Cartesian fan-out on joins.
Audit columns record `_dataset_run_id`, `_silver_publication_id`, `_silver_snapshot`,
`_record_hash`, and `_policy_version`. See [ADR-0009](adr/0009-gold-star-schema.md) and
[physical DDL](../sql/iceberg/gold_contract.sql).

## Feature Store & Return Label contract (Phase 4D)

Three Iceberg tables in `lh.gold`:
- `lh.gold.feat_customer_daily`: Customer RFM, order counts (7d, 30d), spend (7d, 30d, AOV), and return behavior (30d) evaluated as of `as_of_date`. Keyed by `customer_feature_key`. Partitioned by `(as_of_date)`.
- `lh.gold.feat_product_daily`: Product sales velocity (7d, 30d), revenue (7d, 30d, net/gross/discount), and return frequency/refund amounts (7d, 30d). Keyed by `product_feature_key`. Partitioned by `(as_of_date)`.
- `lh.gold.lbl_order_return`: Supervised binary classification label `is_returned \in \{0, 1\}` with configurable return observation horizon (`horizon_days`, default 14 days). Right-censored: immature orders (`order_ts + interval horizon_days days >= as_of_ts`) carry `is_mature = false` and `is_returned = NULL` to prevent label leakage. Keyed by `order_label_key`. Partitioned by `(as_of_date)`.

Point-in-time correctness enforces dual-timestamp cutoff: `order_ts < as_of_ts` and `return_ts < as_of_ts`. All monetary features preserve `DECIMAL(18,2)` and channel `currency`. Managed by independent publication ledger `/runtime/dp3/publication/ledger.json`. See [ADR-0010](adr/0010-features-and-return-labels.md) and [physical DDL](../sql/iceberg/gold_contract.sql).

## Implemented Warehouse Export contract (Phase 4E)

Eight star-schema tables mirrored into PostgreSQL database `sources`, schema `warehouse.*` (`dim_date`, `dim_channel`, `dim_customer`, `dim_seller`, `dim_product`, `fact_orders`, `fact_order_items`, `fact_returns`) defined in [physical DDL](../sql/postgres/003_warehouse.sql).
- Facts cover the 30-day UTC sliding window `[run_date - 29 days, run_date + 1 day)` (`fact_returns` further semi-joined to in-window `fact_orders` / `fact_order_items` to preserve strict FK integrity).
- Composite PKs `(_dataset_run_id, date_key)` and `(_dataset_run_id, channel_key)` enable multi-dataset coexistence with full `FOREIGN KEY`, `NUMERIC(18,2)` `CHECK (>= 0)`, salted PII hashes only, and `SELECT` grants for `trino_ro`.
- Single-connection driver JDBC synchronization (`spark_writer`) guarantees ACID rollback and commits export provenance to `warehouse.export_state` with a recoverable mirror at `/runtime/warehouse/export/ledger.json`. See [ADR-0011](adr/0011-warehouse-export.md) and [Warehouse validation](warehouse-validation.md).

## Benchmark namespace (Phase 4F)

`lh.benchmark` holds benchmark-only tables: `items_<dataset>` / `products_<dataset>` (amplified,
pinned copies of Gold `fact_order_items` / `dim_product` columns, scoped by
`_dataset_run_id = bench_<dataset>`), and per-experiment results `res_*` / `ref_*`. They are not
part of the published Silver/Gold contract and are never read by pipeline jobs. See
[ADR-0012](adr/0012-skew-benchmark.md).

## Reading through Trino (Phase 6)

Trino exposes `iceberg.silver`, `iceberg.gold`, `postgresql.walmart` (customer name/email
masked) and `postgresql.warehouse`, read-only. Bronze stays restricted. Every table is
multi-dataset, so filter `_dataset_run_id`; money is summed per `currency` only. `latest` can be
read mid-chain while `batch_daily` publishes; reproducible results pin
`FOR VERSION AS OF <snapshot>` from the Gold/DP3 ledgers. See
[ADR-0015](adr/0015-trino-query-layer.md).

## Streaming events (Phase 7)

Kafka topics `amazon.order-notifications` and `tiktok_shop.order-webhooks` (key `order_id`)
carry JSON events, `schema_version` 1 ([ADR-0016](adr/0016-streaming-kafka-flink.md)):

| Field | Type | Rule |
|---|---|---|
| `schema_version` | integer | `1`; other values go to the DLQ |
| `event_id` | string | unique per logical event; a retry repeats it |
| `event_type` | string | `order_created` or `order_updated` |
| `stream_run_id` | string | 20 lowercase hex; one per generated stream |
| `channel` | string | `amazon` or `tiktok_shop`, must match the topic |
| `order_id` | string | channel-scoped, as in batch |
| `event_ts` | timestamp (UTC, ISO-8601) | business time; drives windows and lateness |
| `emitted_ts` | timestamp (UTC, ISO-8601) | send time; used for latency |
| `currency` | string | `USD` (both channels in the fixture) |
| `amount` | decimal string | never a float |
| `payload` | object | channel-specific; may contain customer PII, so it stays in Bronze |

Records that fail parsing or the required fields go to `<topic>.dlq`. Flink output (JSON Lines,
`raw/stream/<channel>/<branch>/run=<id>/date=<d>/`) keeps the original event and adds
`_stream_branch` (`accepted`, `late`, `duplicates`, `windows`). In Bronze the tables are
`amazon_order_notifications_raw` and `tiktok_shop_order_webhooks_raw` (standard Bronze audit
schema, partitioned by `_run_date` = event date, `_source_type` = `stream`, `_source_table` =
branch; `windows` are not ingested). Silver/Gold for streaming data are out of scope in Phase 7.

## CDC of `walmart.orders` (Phase 8)

Debezium (ADR-0017) publishes row changes of `walmart.orders` to `platform_cdc.walmart.orders`
(key = `{"order_id": …}`, JSON without schemas). Value = Debezium envelope: `op` (`r` snapshot read,
`c` insert, `u` update, `d` delete), `ts_ms`, `source` (`lsn`, `txId`, …), `before`, `after` (row
images; `REPLICA IDENTITY FULL` gives full `before`). `total_amount` is a decimal string,
`order_ts`/`updated_ts` ISO-8601 UTC strings. A delete is followed by a tombstone (null value).
`walmart.customers` is not captured.

| Table | Grain | Key columns | Notes |
|---|---|---|---|
| `bronze.walmart_orders_cdc` | one Kafka record | `_kafka_topic`, `_kafka_partition`, `_kafka_offset` (unique) | raw key/value, parsed envelope fields, `_parse_status`, audit columns; tombstones kept |
| `silver.walmart_orders_cdc_current` | one order | `order_id` | typed business columns, `is_deleted`, `_cdc_op`, `_cdc_lsn`, `_cdc_ts_ms`, Kafka coordinates of the applied event |
| `silver.quarantine_walmart_orders_cdc` | one rejected event | Kafka coordinates | `_error_reason` |

Silver keeps the current state with soft deletes; an event is applied only if its `(lsn, offset)` is
greater than the stored one. These tables are independent of the published batch Silver/Gold tables
and of the three batch datasets.

## Governance metadata (Phase 9)

DataHub catalogues the contracts above without changing them ([ADR-0018](adr/0018-governance-datahub.md)).
Raw PII (tag `PII`) lives only in `sources.walmart.customers`, Bronze `walmart_customers_raw`, the
JSONL Bronze tables (`<channel>_orders_raw` for Amazon/TikTok Shop/Shopee/Lazada and
`walmart_orders_export_raw`), stream Bronze, MinIO `raw/<channel>` and `raw/stream/<channel>`, and the
stream topics with their DLQs. Silver, Gold, the warehouse, Silver quarantine and the CDC chain hold no
clear name or e-mail. Lineage follows the ledgers: Bronze completion records, Silver slices/accounting,
Gold/DP3 publications and warehouse export runs; descriptions, domains and glossary terms are in
`datahub/metadata/metadata.yml`.

## Return risk contract (M0)

[ADR-0019](adr/0019-return-risk-mlops-and-app.md) reserves these opt-in tables for DP5.
Existing jobs do not populate them. The [Gold DDL](../sql/iceberg/return_risk_contract.sql)
and [PostgreSQL migration](../sql/postgres/004_return_risk.sql) share one prediction schema.

| Relation | Grain and retention |
| --- | --- |
| `lh.gold.pred_order_return_risk` | Historical prediction per dataset, channel, order, scoring day, model name/version and feature policy. Partition by scoring day. |
| `warehouse.pred_order_return_risk` | One active prediction per dataset/channel/order in the matching DP4 window. |
| `warehouse.risk_order_features` | One approved feature vector and raw contributions per prediction key. Feature date, hash and version live on its parent. |
| `warehouse.risk_customer_latest`, `warehouse.risk_product_latest` | One vector per dataset/channel/entity at the published day close for next-day simulation. |
| `warehouse.risk_export_state` | One active scoring publication per dataset. Ledger stores DP4 pin, all input snapshots, policy versions, report reference and reconciliation totals. |

Use lowercase SHA-256 of the compact UTF-8 JSON array of strings
`[_dataset_run_id, channel, order_id, scoring_as_of_date, _model_name, _model_version, _feature_policy_version]`
in that order, with ISO date and unescaped Unicode, for prediction_key. Hash canonical,
sorted allowlisted feature JSON separately. Store money as DECIMAL(18,2) by currency.
The score is order-time risk. Under full refunds, multiply the unrounded probability by
net_amount and round once to cents, half up. Store probability separately at four decimals.

At exclusive UTC midnight after scoring day, classify deleted and cancelled orders first,
then observed returns, then mature non-returns, then OPEN. Only OPEN enters the queue.
Maturity depends on the horizon even for early returns. Use features from the prior UTC day.
Do not expose a score as remaining risk. Validate each vector against its approved schema.
No raw PII, PII hashes or labels in the vectors. DP5 must verify Iceberg constraints, business
keys, order references and publication metadata before publishing. No FK to the eight DP4
tables because DP4 replaces its rows independently.

### Additive migration

1. For a new deployment bootstrap core, Gold and the normal DP4 export first. For an existing
   deployment keep its eight warehouse tables and export ledger untouched.
2. Before M3 publication execute the standalone Iceberg DDL in a Spark session with catalog
   `lh`, namespace `gold` and UTC. Execute 004 in one transaction as `spark_writer` on
   `sources`. Neither migration is loaded by the existing DP4 bootstrap.
3. Verify columns, types, partition spec and privileges against both DDLs before enabling
   writes. Reapplying CREATE IF NOT EXISTS preserves rows but does not repair schema drift.
   If verification fails leave DP5 disabled and retain all objects for reconciliation.
4. Run `make test-risk-ddl` and `make test-risk-iceberg` for isolated migration checks.
   They do not connect to the local stack. Live Lakekeeper and Trino parity is an M3 check.

### DP5 · Phạm vi thử nghiệm M3

[ADR-0022](adr/0022-risk-candidate.md) áp dụng DDL M0 cho
`lh.gold.candidate_pred_order_return_risk` và năm bảng trong `sources.warehouse`
với tiền tố `candidate_`. Tên cột, khóa, kiểu số và partition giữ nguyên.
Index hàng đợi có tên `candidate_risk_queue_idx`. Migration cộng thêm chạy
trong `make score-return-risk`. Bảng chính thức giữ nguyên tới M4.

Một run có tối đa một publication trong `candidate_risk_export_state`.
Đọc dự đoán theo cả `_dataset_run_id` và `_scoring_publication_id`, ghép
`candidate_risk_order_features` bằng `prediction_key`. So pin DP4 trong
`ledger.pins.dp4` với SHA-256 của JSON chuẩn hóa cho đúng run trong
`warehouse.export_state.ledger.runs` trước khi sử dụng. Pin huấn luyện nằm
ở `pins.model.training`, pin chấm điểm ở `pins.snapshots`.

`features` của từng đơn là vector đã xử lý tại D−1 kết hợp thông tin khi đặt.
`contributions.probability` giữ xác suất gốc dạng chuỗi cho parity ở M4.
Hai bảng `candidate_risk_customer_latest` và `candidate_risk_product_latest`
giữ lịch sử cuối ngày chấm điểm, có thể chứa JSON null. Lọc
`operational_state = 'OPEN'` trước khi xếp hạng và cộng giá trị theo currency.

### M4 · Publication active và API

Theo [ADR-0023](adr/0023-risk-serving.md), DP5 ở chế độ active áp dụng
DDL M0 theo đúng tên bảng chính thức. Dữ liệu M3 vẫn tồn tại độc lập.
Cùng run và candidate đã qua kiểm tra có cùng publication ID và hash nội
dung, nhưng mỗi bảng Iceberg có snapshot riêng. Ledger active nằm ở
`/runtime/ml/scoring/ledger.json`. Đọc snapshot từ đúng phạm vi.

Control Tower tính doanh thu đơn theo ngày đặt, bỏ deleted/cancelled.
Tiền hoàn theo ngày hoàn nằm trong cửa sổ, gồm cả hoàn của đơn cũ.
Tỷ lệ hoàn 14 ngày dùng số đơn đã mature và quan sát hoàn trong horizon
chia số đơn mature. Gom item về một dòng mỗi đơn trước khi join. Nếu có
nhiều seller hoặc category, doanh thu đơn vào nhóm Mixed ở chiều tương ứng.
Refund ghi theo seller và category thực tế của sản phẩm hoàn.

`app_ro` được SELECT trên export_state, fact_orders, fact_order_items,
fact_returns, dim_product và các bảng DP5 đã tạo. Không cấp SELECT trên
dim_customer, không đọc Walmart. API không trả khóa khách hàng, tên, email
hay hash PII. Không ghi kết quả mô phỏng xuống bảng prediction.
