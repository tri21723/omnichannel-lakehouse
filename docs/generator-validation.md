# Batch/load validation — 2026-11-12

Validated against the local PostgreSQL + MinIO core stack with the non-root generator
credentials. Host tests used Python 3.12; container execution used Python 3.11.11.

## Automated checks

- `make format check`: all linters and 23 tests passed.
- `make config-core`: Compose validates.
- `make build-generator`: image builds from pinned runtime/dependencies.
- `make init-core`: TEMPORARY privilege bootstrap succeeds without deleting data.
- `make gen-sources verify-sources`: completed twice for the identical config.
- Second load reports changed=0 in all five relational tables.

Dataset run_id: `b1e64afaff0176de180a`.

| Source | Physical JSONL rows | Unique orders | Duplicate rows |
| --- | ---: | ---: | ---: |
| Amazon | 3,120 | 3,000 | 120 |
| Lazada | 3,120 | 3,000 | 120 |
| Shopee | 3,120 | 3,000 | 120 |
| TikTok Shop | 3,120 | 3,000 | 120 |
| Walmart | 3,120 | 3,000 | 120 |
| Total | 15,600 | 15,000 | 600 |

| Walmart table | Reconciled rows | Changed on second load |
| --- | ---: | ---: |
| customers | 200 | 0 |
| products | 20 | 0 |
| orders | 3,000 | 0 |
| order_items | 3,000 | 0 |
| returns | 300 | 0 |

S3 verification uses boto3 to stream every object, recompute SHA-256/bytes/row count,
compare the complete object inventory for the selected run and verify the completion
manifest. SQL verification uses temporary staging and compares every exported column
against matching source rows; it does not upsert business data.

Unit tests independently measure duplicate/skew/return counts, byte-identical replay,
channel schema drift, timezone/currency behavior, exact amount arithmetic, config
round-trip identity, corruption detection, publication ordering and failed uploads.

Runtime logs included:

```text
{"event": "reconciliation_passed", "remote": true, "database": true, "run_id": "b1e64afaff0176de180a"}
```

No credentials or full synthetic payloads are included in this report. Raw data remains
in MinIO and the generator named volume, not Git. This dataset is ready for the first
Bronze pipeline. Million-row performance, stream late/dedup/burst and CDC remain
unimplemented/unmeasured; the entire original Phase 2 checklist is not marked complete.

## M1A

Measured 2026-12-22. The v1 regression vectors in
[test_ml_batch.py](../generators/tests/test_ml_batch.py) use manifests captured from
`2f2de4d` before changing the generator. All three original run IDs and manifest bytes
matched after the change. Verification recomputes every listed JSONL checksum.

Two separate output roots from [ml.yaml](../generators/fixtures/ml.yaml) produced
byte-identical files for `a357ac39beb97a574d58`. Manifest SHA-256 was
`7a5d1ca5fcbb9ea5a633c7d30dcf9b1e2231549459ef81d474f7873615c1ba4e`.
Each of 600 channel-days has 40 unique orders plus two duplicates (rounded daily).

| Channel | Unique | JSONL | Returned | Buyers | SKUs | Sellers | Orders without prior-day buyer history |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Amazon | 4,800 | 5,040 | 677 | 500 | 80 | 20 | 583 |
| Lazada | 4,800 | 5,040 | 611 | 496 | 80 | 20 | 620 |
| Shopee | 4,800 | 5,040 | 760 | 500 | 80 | 20 | 594 |
| TikTok Shop | 4,800 | 5,040 | 423 | 500 | 80 | 20 | 601 |
| Walmart | 4,800 | 5,040 | 636 | 500 | 80 | 20 | 594 |
| Total | 24,000 | 25,200 | 3,107 | 2,496 | 400 | 100 | 2,992 |

2,319 of 2,496 buyers had multiple distinct orders. The final column counts all orders
on a buyer's first UTC purchase day (12.47% of orders). All 14 delay values occurred.
Full-lifecycle returns include future events beyond April 30. Never use these totals
as observed labels at that date.

| Development seed | Overall | Electronics | Home | Fashion |
| --- | ---: | ---: | ---: | ---: |
| 42 | 12.95% | 7.53% | 11.05% | 22.47% |
| 43 | 13.64% | 8.22% | 13.94% | 21.26% |
| 44 | 13.46% | 7.29% | 13.23% | 22.32% |

These are deterministic generator draws across all 120 days. They measure fixture
behavior only. The held-out model test belongs to M2.

The isolated one-day run (`make test-ml-bronze`, ID `cdd6c6f19b46ede1b5b6`) passed
all six DP1 selections twice. For the 120-day run,
`make test-ml-bronze ML_DAYS=120 ML_BRONZE_SCOPE=edges` verified both MinIO uploads
and both PostgreSQL loads. Second load changed zero rows in all five tables.
The first and last day replayed unchanged across 12 selections. All other dates passed
the bounded JSONL and JDBC staging checks. The local Spark catalog is isolated from
the normal Lakekeeper warehouse and no persistent dataset was published.

Full run: `make test-ml-bronze ML_DAYS=120 ML_BRONZE_SCOPE=all` passed on the same
fixture. All 720 distinct batch IDs (600 JSONL and 120 JDBC) had exactly one completed
write and one verified incremental skip. Every replay preserved the ledger bytes and
Iceberg snapshot IDs. The 10 Bronze tables held 42,302 physical rows matching the
manifest across all dates. JSONL accounted for 25,200. The 17,102 JDBC rows comprised
4,800 orders, 4,800 items, 636 returns, 4,241 daily customer records and 2,625 daily
product records. Daily entity counts include repeat appearances across dates. For
Silver, Walmart uses JDBC only. Its JSONL export is a reconciliation source.
