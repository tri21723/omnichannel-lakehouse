# Return Risk Guard & Merchant Control Tower

> **M0–M5 đã triển khai cho demo local `v0.10-return-risk-app` trên nền `v0.9-governance`.** Xem [kết quả nghiệm thu và giới hạn](benchmarks/return-risk-release.md). Các ngưỡng bên dưới là mục tiêu thiết kế. M6–M8 là các mốc độc lập.

## Mục lục

1. [Bài toán của merchant](#product)
2. [Bảo toàn Phase 0–9](#contracts)
3. [Luồng dữ liệu và chế độ demo](#architecture)
4. [Dataset và lịch thực nghiệm](#data)
5. [Huấn luyện, scoring và phục hồi](#ml)
6. [Ứng dụng và API](#app)
7. [Hạ tầng và phân quyền](#infra)
8. [Airflow và DataHub](#governance)
9. [Lộ trình M0–M8](#roadmap)
10. [Thực nghiệm và kiểm thử](#tests)
11. [Rủi ro và điều kiện phát hành](#release)

<a id="product"></a>
## 1. Bài toán của merchant

Nếu đội vận hành chỉ kiểm tra được K đơn mỗi ngày, họ nên ưu tiên đơn nào, vì sao và kiểm tra điều gì? MVP dùng xác suất có ít nhất một lần hoàn trong **14 ngày kể từ lúc đặt đơn** để hỗ trợ quyết định. Đơn vị dự đoán là một đơn của một kênh trong một dataset.

- **Merchant Control Tower** theo dõi doanh thu, hoàn hàng và mức tập trung theo seller trên Walmart, Amazon, TikTok Shop, Shopee và Lazada.
- **Return Risk Guard** xếp hạng đơn còn mở, giải thích các yếu tố tăng điểm, gợi ý kiểm tra và cho phép mô phỏng đơn mới.
- **Engineering Proof** cho phép truy vết một điểm về model, tập feature, publication và snapshot Iceberg. Thực nghiệm đo riêng tác động của lịch sử DP3, nhãn chưa trưởng thành và leakage.

Nền tảng đã có [Gold, DP3 và Warehouse](data-model.md), [quy tắc DP3](adr/0010-features-and-return-labels.md), [export 30 ngày](adr/0011-warehouse-export.md), Trino chỉ đọc, DataHub và database/role `mlflow` trong [bootstrap PostgreSQL](../docker/core/roles.psql). MVP tận dụng các thành phần này. Việc chấm đơn lịch sử là mô phỏng tại thời điểm đặt hàng. Live scoring trong MVP là yêu cầu từ simulator. Xử lý trực tiếp đơn phát sinh trên Kafka thuộc M8.

<a id="contracts"></a>
## 2. Bảo toàn Phase 0–9

Tuân thủ [AGENTS.md](../AGENTS.md) và [ADR-0001](adr/0001-versions.md).

1. **Bảo toàn ba dataset batch hiện hữu**
   - Small fixture: `186ae107d0793d2ee237` (375 đơn)
   - Default reference: `b1e64afaff0176de180a` (15.000 đơn)
   - Orchestration e2e: `5f552019ee41c24af95f` (300 đơn)
   - Không sửa đổi mã `run_id`, byte output JSONL hay dữ liệu đã nạp của 3 dataset này.
2. **Giữ nguyên** toàn bộ bảng Bronze, Silver, Gold (`dim_*`, `fact_*`, `feat_*`, `lbl_order_return`) và 8 bảng `warehouse.*` hiện có. Bổ sung bảng dự đoán, feature phục vụ ứng dụng và trạng thái export riêng.
3. **Viết ADR** tại `docs/adr/0019-return-risk-mlops-and-app.md` trước khi thêm thư mục cấp cao (`ml/`, `app/`), Compose profile mới (`ml`, `app`) và ghim phiên bản thư viện mới.
4. **Giữ nguyên version đã pin và cổng theo `AGENTS.md` §5.** Dịch vụ mới dùng port chưa cấp phát và chỉ bind `127.0.0.1`.
5. **Tách tiền tệ và bảo vệ PII** bằng cách không cộng gộp chéo `USD` và `VND`. Không bao giờ đưa PII rõ (`full_name`, `email`) vào feature, model artifact, bảng dự đoán hay giao diện Web.
6. **Khóa Spark driver** cho mọi Spark job mới qua `/runtime/locks/spark-driver.lock` và pool `spark_driver`. Chạy lại 2 lần cùng tham số không nhân đôi dữ liệu và không tạo bản ghi ledger thừa.
7. **Bảo toàn publication cũ.** Ledger chung và snapshot hiện hành có thể đổi khi thêm dataset. So sánh số dòng, hash bản ghi và tổng theo currency của từng scope cũ. Kiểm tra archive và snapshot cũ còn đọc được. Cấm ghi đè scope khác khi thay partition chung ngày.
8. **Phê duyệt phạm vi.** ADR-0019 ghi rõ các thay đổi dự kiến. Trước khi triển khai thư mục cấp cao, dịch vụ hay dependency nặng mới, xin xác nhận theo §9 của AGENTS.md. Ghi migration bổ sung cho DB đã khởi tạo.

<a id="architecture"></a>
## 3. Luồng dữ liệu và chế độ demo

```mermaid
flowchart LR
    G["Gold facts và dimensions"] --> X["Feature tại thời điểm đặt"]
    F["DP3 customer và product D-1"] --> X
    X --> T["Training và calibration"]
    L["DP3 mature labels theo cutoff"] --> T
    T --> M["MLflow Registry"]
    M -->|pin version| S["DP5 scoring"]
    X --> S
    S --> P["Iceberg gold.pred_order_return_risk"]
    P --> W["PostgreSQL warehouse"]
    F -->|latest| W
    G -->|DP4 và trạng thái quan sát| W
    W --> A["FastAPI và Web UI"]
    M -->|model cho simulator| A
    Q["Trino tùy chọn"] --> A
    P --> E["Đánh giá độc lập"]
    L --> E
    S --> R["Scoring ledger"]
    R --> H["DataHub lineage"]
```

| Chế độ | Thành phần | Khả năng |
|---|---|---|
| Đọc kết quả | Core + App | Dashboard, queue, giải thích và provenance đã publish |
| Demo | Core + MLflow + App | Thêm What-If với model đã nạp, mục tiêu RAM tổng 1,6 GiB |
| Kiểm tra snapshot | Demo + Query và phụ thuộc catalog | Thêm Trino, mục tiêu tổng 3,3 GiB |
| Chuẩn bị dữ liệu | Core + Batch, chạy tuần tự với trainer và scoring theo nhu cầu | Đọc snapshot, chuẩn bị feature, train, export và đối soát |

Tắt Spark sau khi publish. Chạy governance riêng theo [ADR-0018](adr/0018-governance-datahub.md). Đo RAM đỉnh cả profile và từng container khi idle, nạp model và nhận request.

<a id="data"></a>
## 4. Dataset và lịch thực nghiệm

### 4.1. Tương thích generator và Bronze

[Generator hiện tại](../generators/common/orders.py) chọn đơn hoàn bằng lấy mẫu đồng đều. Với 60 đơn/ngày/kênh, cách gán ID chỉ tạo 12 khách và tối đa 20 sản phẩm mỗi kênh. Mỗi đơn có một dòng, discount bằng 0, refund toàn phần. Dùng fixture riêng để đo giá trị lịch sử khách hàng và sản phẩm.

- Trong [config.py](../generators/common/config.py), tách `contract_payload()`. Mode `uniform` serialize đúng tập trường và giá trị cũ của `batch-v1`, loại toàn bộ trường ML kể cả mặc định khỏi payload hash và manifest. Mode `correlated` dùng `batch-v2-ml` và hash cả cấu hình ML đã chuẩn hóa. Giữ ID 20 ký tự hex.
- Cập nhật cả ghi/đọc manifest trong [dataset.py](../generators/batch/dataset.py), load Walmart và [select_files()](../spark/lib/bronze_input.py). Generator và Bronze cùng kiểm tra danh sách phiên bản cho phép, cặp mode/contract, ID tính lại, checksum và inventory. Dùng test vector chung, từ chối contract lạ hoặc manifest bị sửa.
- So sánh byte JSONL và manifest của ba fixture cũ với baseline trước thay đổi. Sinh vào hai nơi trống để test replay thực sự. Giữ ground truth riêng cho dataset ML, loại biến ẩn khỏi mọi đầu vào model.

### 4.2. Fixture tại `generators/fixtures/ml.yaml`

```yaml
seed: 42
start_date: "2026-01-01"
days: 120
orders_per_day_per_channel: 40
return_model: correlated
ml:
  customers_per_channel: 500
  products_per_channel: 80
  sellers_per_channel: 20
  recent_customer_sampling_weight: 0.60
  new_customer_sampling_weight: 0.10
  target_return_rate: 0.13
  defect_product_share: 0.10
  high_risk_customer_share: 0.08
  discount_probability: 0.30
  return_delay: {min_days: 1, max_days: 14}
```

- Dự kiến 24.000 đơn duy nhất và khoảng 3.120 đơn hoàn khi quan sát đủ hạn. Các pool có giới hạn 2.500 khách, 400 SKU và 100 seller. Báo cáo số thực dùng, tỷ lệ khách quay lại và tỷ lệ thiếu lịch sử D−1. Lấy mẫu từ ba nhóm khách gần đây, khách mới và khách cũ còn lại theo trọng số 60/10/30, chuẩn hóa lại khi nhóm trống. Hiệu chỉnh mục tiêu theo pool thực tế trước khi khóa fixture.
- Dùng `stable_seed` với luồng ngẫu nhiên riêng cho khách, SKU, seller, giá, thời gian, hoàn và độ trễ. Nhiều SKU cùng seller, giá theo category, chiết khấu hợp lệ. Giữ một dòng/đơn và hoàn toàn bộ net trong MVP để đối soát Walmart. Bỏ biến hằng khỏi model.
- Sinh xác suất bằng sigmoid của intercept, category, chất lượng SKU/seller ẩn, xu hướng khách ẩn, qty, giá tương đối, discount, kênh, mùa vụ và nhiễu. Hiệu chỉnh intercept trên seed phát triển. Tách đơn vị USD/VND. Kiểm tra tín hiệu theo nhiều seed, phân phối delay và tỷ lệ hoàn theo nhóm. Không điều chỉnh generator theo kết quả final test.

<a id="fixture-calendar"></a>
### 4.3. Lịch UTC và nhãn có thể quan sát

Theo [dp3_labels.py](../spark/lib/dp3_labels.py), cutoff của ngày D là 00:00 UTC ngày D+1. Đơn mature khi `order_ts + 14 days < cutoff`. Chấp nhận hoàn tại đúng cuối horizon nếu `return_ts < cutoff`. Đơn chưa mature giữ `is_returned = NULL` kể cả khi đã thấy sự kiện hoàn.

| Ngày đặt năm 2026, gồm hai đầu | Vai trò | Số đơn dự kiến | Ngày chốt nhãn cuối ngày UTC |
|---|---|---:|---|
| D1–30 · 01/01–30/01 | Warm-up | 6.000 | Chỉ tích lũy lịch sử |
| D31–57 · 31/01–26/02 | Train | 5.400 | 12/03 |
| D58–71 · 27/02–12/03 | Chờ nhãn train | 2.800 | Vẫn đóng góp lịch sử |
| D72–78 · 13/03–19/03 | Validation 4 ngày, calibration 3 ngày | 1.400 | 02/04 |
| D79–92 · 20/03–02/04 | Chờ nhãn validation và calibration | 2.800 | Khóa model trước test |
| D93–106 · 03/04–16/04 | Final test | 2.800 | 30/04 |
| D107–120 · 17/04–30/04 | Chưa mature | 2.800 | Xét trạng thái riêng |

- Tách `training_cutoff_ts` (13/03 00:00), `label_as_of_date` theo từng tập, `feature_as_of_date` theo từng đơn, `scoring_as_of_date` và `evaluation_as_of_date`. Hai ngày cuối cùng cùng là 30/04 trong demo. Dùng DP3 labels tại 12/03, 02/04 và 30/04. Kiểm tra đúng horizon, policy, run và Gold pin cho từng bảng/ngày.
- Hạn quan sát muộn nhất của train phải trước đơn validation đầu tiên. Hạn muộn nhất của validation và calibration phải trước đơn test đầu tiên. Chọn model và hiệu chỉnh sau khi nhãn hai phần đã sẵn sàng. Không dùng lại calibration để chọn tham số. Chốt toàn bộ trước khi xem test.
- Test hồi quy lịch 45 ngày cũ với ngày chốt 14/02. Đơn ngày 31/01 đã mature. Từ 01/02 đến 14/02 có 4.200 đơn chưa mature nếu sinh 300 đơn/ngày. Kiểm tra 23:59:59, 00:00:00 và đúng hạn.
- Benchmark 7, 30, 60 và 120 ngày trên cùng tài nguyên. [DP3](../spark/lib/dp3_features.py) ghép DataFrame từng ngày bằng `unionByName`. Đo thời gian, RAM, kích thước plan và số file. Nếu cần, chia nhóm ngày bằng `--as-of-date` với mode incremental và đối soát kết quả với mẫu nhỏ chạy `--all-dates`. Chỉ tính labels cho các mốc cần thiết.

<a id="ml"></a>
## 5. Huấn luyện, scoring và phục hồi

### 5.1. Một contract feature cho ba đường chạy

`ml/contracts/features.yaml` khai báo grain, kiểu, thứ tự, giá trị mặc định, thời điểm sẵn có và phiên bản. `ml/features/` chứa validation và biến đổi. `ml/inference/` dùng chung predictor, explanations và decision policy cho `ml/train.py`, `spark/jobs/dp5_return_risk/main.py` và FastAPI.

- `ml/dataset.py` chọn đúng `_dataset_run_id`, pin snapshot từng bảng, kiểm tra `table_date_provenance` bằng [ledger DP3](../spark/lib/dp3_publish.py). Với đơn ngày D, join customer và product tại D−1 theo run, channel và entity ID. Xác nhận `feature.as_of_ts <= order_ts`. Nếu thiếu cả partition phải báo lỗi. Nếu entity mới hoặc chưa có đơn, dùng prior an toàn, số đếm 0 và cờ cold-start riêng cho khách/SKU.
- Chỉ dùng dữ liệu có tại lúc đặt. Ví dụ gồm channel, category, fulfillment_type, total_qty, giờ UTC, cuối tuần, đơn và hoàn lịch sử 7d/30d theo [DDL](../sql/iceberg/gold_contract.sql). Bảo đảm một dòng mỗi đơn sau join. Thuộc tính dimension thay đổi phải có phiên bản đúng thời điểm hoặc loại khỏi feature. Fixture dùng thuộc tính tĩnh. Kiểm tra thêm dữ liệu tương lai không làm đổi vector cũ.
- Dùng `discount_amount / gross_amount`, `net_amount / aov_30d`, `net_amount / median_train` theo channel và currency. Xử lý mẫu số 0, thiếu lịch sử và category lạ. Fit median, encoder, scaler trên train. Đóng gói cùng model và calibrator. Chặn ID thô, PII, biến ẩn, trạng thái sau đặt và kết quả hoàn của đơn đích bằng danh sách cột cho phép.
- Tách nhãn khỏi vector. Join `lbl_order_return` theo run, order_key, đúng ngày nhãn và horizon 14. Train, validation, calibration và test sạch yêu cầu `is_mature = true`. DP5 phải score được khi bảng nhãn vắng mặt.

### 5.2. Huấn luyện và quản lý phiên bản

Dùng business rule, Logistic Regression chuẩn hóa và LightGBM. Chọn ứng viên trên validation, ưu tiên sigmoid calibration trên phần riêng. Chỉ so sánh isotonic trong nội bộ tập phát triển nếu đủ mẫu. Chốt K, ngưỡng tier và điều kiện phát hành trước final test theo §10.

Đăng ký `omnichannel_return_risk` trong MLflow. Lưu run ID, seed, git commit, môi trường, split/cutoff, horizon, dataset, Gold/DP3 publication ID, snapshot của **mọi** bảng đã đọc, phiên bản feature/label/policy, schema, thống kê train, metric và artifact hash. Lưu riêng provenance huấn luyện và scoring. Chỉ chuyển alias `@champion` sang phiên bản đã vượt kiểm tra, giữ phiên bản trước để rollback.

Dùng `pred_contrib=True` của LightGBM hoặc TreeExplainer cho cây, đóng góp tuyến tính cho logistic. Chọn tối đa ba yếu tố tăng điểm, bỏ bias, ghi thang điểm gốc trước calibration. Mã lý do như `HIGH_PRODUCT_RETURN_RATE_30D` phải khớp giá trị thực tế. Policy riêng ánh xạ lý do sang gợi ý kiểm tra. Diễn giải rõ giới hạn suy luận nhân quả.

### 5.3. DP5 và các bảng phục vụ ứng dụng

`dp5_return_risk` nhận `--run-id`, `--run-date` (ngày scoring UTC), `--mode` (`full` hoặc `incremental`) và `--verify`. Resolve alias một lần trước khi tạo attempt, pin version và artifact digest qua retry. Tách điểm bất biến lúc đặt khỏi trạng thái quan sát tại ngày scoring. Cùng một lần chạy lại phải dùng đúng bộ pin. Việc chấm lại bằng version mới tạo lịch sử mới.

| Đích | Grain và dữ liệu phải lưu |
|---|---|
| `lh.gold.pred_order_return_risk` | Partition `scoring_as_of_date`. Một dòng theo run, channel, order_id, ngày scoring, model name/version và feature policy. `prediction_key` là SHA-256 của tuple chuẩn hóa này. Giữ nhiều version. |
| `sources.warehouse.pred_order_return_risk` | Publication active trong cửa sổ DP4 theo run. PK prediction_key, unique một dòng mỗi run/channel/order đang phục vụ, kiểm tra score trong [0,1] và exposure không âm. |
| `warehouse.risk_order_features` | Một vector và các đóng góp theo prediction_key. Đọc ngày feature, phiên bản và hash từ bảng prediction. Chỉ giữ cột đã duyệt để xem lại lịch sử D−1. |
| `warehouse.risk_customer_latest`, `warehouse.risk_product_latest` | Theo run, channel và entity, có ngày và publication. Dùng lịch sử đã chốt cuối ngày D cho simulator đơn D+1. Replay đơn cũ dùng vector đã lưu. |
| `warehouse.risk_export_state` | Một bản ghi active theo run, liên kết DP4, scoring publication, model, snapshot, hash và ngày dữ liệu. Cho phép phục hồi ledger và đọc provenance khi Trino tắt. |

Prediction lưu order_key, customer_key, channel_key, order_ts, order_date_key, currency, net_amount, is_mature, operational_state, risk_score DECIMAL(18,4), risk_tier, expected_refund_amount DECIMAL(18,2), top_reason_1..3 và recommended_action. Ghi `_dataset_run_id`, `_model_name`, `_model_version`, `_mlflow_run_id`, `_gold_publication_id`, `_dp3_publication_id`, `_record_hash`, phiên bản feature và decision policy. Lưu vector đã duyệt hoặc tham chiếu snapshot đủ để tái tạo. Nếu đầu vào hay policy đổi dưới cùng khóa, yêu cầu revision có truy vết và giữ snapshot cũ.

### 5.4. Commit, đối soát và recovery

1. **PREPARED** ghi attempt, khóa driver và kiểm tra DP4 cùng run, Gold pin, ngày export. Truyền rõ `--run-date 2026-04-30` cho DP4 demo. [Mặc định DP4](../spark/lib/warehouse_input.py) có thể lấy ngày return cuối cùng, vượt qua cutoff.
2. **ICEBERG_COMMITTED** thực hiện MERGE theo scope trong `spark/lib/return_risk_publish.py`. So hash trước khi ghi để replay giống hệt không tạo snapshot. Lưu snapshot và định danh attempt có thể tra lại.
3. **WAREHOUSE_COMMITTED** dùng một giao dịch JDBC của `spark_writer` cập nhật bảng phục vụ, thay phiên bản active, loại dữ liệu ngoài cửa sổ và ghi export state. Kiểm tra DP4 pin trong giao dịch. Rollback toàn bộ phần PostgreSQL khi lỗi.
4. **VERIFIED → COMPLETED** so sánh đúng scope active, PK, FK, row count, hash, tổng exposure theo currency. Ghi nguyên tử file `/runtime/ml/scoring/ledger.json` và archive. Nếu crash sau commit, tra snapshot và export state trước khi tiếp tục. Chỉ chạy lại bước thiếu, dừng nếu pin mâu thuẫn. DataHub chỉ đọc ledger completed.

Mỗi storage có ranh giới commit riêng. API đọc publication nhất quán trong một transaction. Nếu DP4 đã đổi còn DP5 chưa khớp, báo dữ liệu rủi ro đang cập nhật và tiếp tục phục vụ Control Tower.

<a id="app"></a>
## 6. Ứng dụng và API

### 6.1. Trạng thái đơn và giá trị rủi ro

Tại cutoff đầu ngày kế tiếp, xét đơn đã phát sinh và chỉ dùng sự kiện đã quan sát. Ưu tiên `DELETED`, `CANCELLED`, rồi `RETURNED` nếu có hoàn hợp lệ trước cutoff, `CLOSED_NO_RETURN` nếu đã mature, còn lại `OPEN`. Tính từ facts đã pin. [DP3](../spark/lib/dp3_labels.py) ẩn kết quả của đơn chưa mature nên `is_mature = false` chưa đủ để đưa vào queue. Test đơn đặt 05/02, hoàn 08/02, xem 14/02 phải là `RETURNED`.

- Chỉ xếp hạng `OPEN`. Hiển thị ngày đặt, hạn, thời gian còn lại và **điểm tại lúc đặt**. Với giả định hoàn toàn phần, exposure ban đầu = xác suất hoàn trong horizon × net_amount, làm tròn tiền một lần. Chỉ cộng theo currency.
- Tổng trên queue là tổng exposure ban đầu của các đơn còn mở. Không dùng để dự báo số tiền sẽ hoàn trong 14 ngày tiếp theo hay số tiền tiết kiệm nhờ can thiệp. Khi hỗ trợ hoàn một phần, dùng xác suất nhân kỳ vọng giá trị hoàn có điều kiện. Rủi ro còn lại theo tuổi đơn cần mô hình riêng, có thể nghiên cứu survival analysis sau MVP.

### 6.2. Ba tab trong một container FastAPI Python 3.11

Dùng HTML/CSS tĩnh và ECharts hoặc Chart.js. Thanh provenance chung chọn dataset, thời điểm, phiên bản thực sự đã score, DP3 publication và snapshot. Ba dataset cũ mở Control Tower. Các tab ML nêu rõ khi thiếu publication phù hợp.

| Tab | Người dùng có thể làm gì |
|---|---|
| Merchant Control Tower | Xem doanh thu đơn, refund quan sát và doanh thu sau hoàn riêng USD/VND trong cửa sổ Warehouse. So sánh ngày, kênh, seller và category. Tính tỷ lệ hoàn 14 ngày trên cohort đã mature, công khai mẫu số, tránh nhân bản khi join. |
| Return Risk Guard | Chọn K theo năng lực xử lý, lọc tier/channel/category, sắp xếp theo risk, exposure trong một currency hoặc hạn còn lại. Xem lịch sử D−1, lý do và gợi ý QC/xác nhận kích cỡ. |
| What-If & Engineering Proof | Thử thay đổi qty/discount, tính lại các biến phụ thuộc, so điểm với cùng model. Xem calibration, ablation, snapshot inspector khi Trino khả dụng. |

### 6.3. API dự kiến

| Endpoint | Hợp đồng |
|---|---|
| `GET /healthz` | PostgreSQL bắt buộc. Báo riêng khả năng simulation và Trino. |
| `GET /api/v1/provenance` | Run, cutoffs, publication, model và snapshot từ export state. |
| `GET /api/v1/control-tower/summary` | KPI theo run và currency, chuỗi thời gian và phân nhóm. |
| `GET /api/v1/risk-guard/orders` | Hàng đợi OPEN, phân trang ổn định, filter, K và sort. |
| `GET /api/v1/risk-guard/orders/{channel}/{order_id}` | Prediction, feature snapshot theo đơn, contributions và policy. Không trả tên, email hay hash của chúng. |
| `POST /api/v1/risk-guard/simulate` | Validate đầu vào, nạp model cùng version với publication, dùng feature đúng ngày và trả score, reasons, version. Nếu thiếu model phù hợp, tắt riêng simulator. |
| `GET /api/v1/ablation/report` | Kết quả đã đo theo model, seed và split. |
| `GET /api/v1/lakehouse/snapshots` | Chỉ đọc metadata snapshots của fact_orders và prediction qua Trino khi bật. |

Bắt buộc `run_id` cho mọi truy vấn theo dataset. Cache artifact theo version và digest. Đo p50/p95 sau warm-up và thời gian tải lạnh. Kiểm tra giao diện khi MLflow, Trino hoặc cả hai tắt.

<a id="infra"></a>
## 7. Hạ tầng Docker Compose, Port, Tài nguyên & Bảo mật

### 7.1. Cổng bổ sung theo AGENTS.md §5

| Dịch vụ | Profile | Host Binding | Ghi chú |
|---|---|---|---|
| `mlflow` | `ml` | `127.0.0.1:5000` | MLflow Tracking Server & Model Registry |
| `risk-app` | `app` | `127.0.0.1:8086` | FastAPI + Return Risk Guard & Control Tower UI |

### 7.2. Giới hạn RAM & Healthcheck (`AGENTS.md` §4)

| Container | Compose file | `mem_limit` | Phụ thuộc tối thiểu | Healthcheck |
|---|---|---|---|---|
| `mlflow-init` | `docker/compose.ml.yml` | `128m` | `postgres`, `minio` | One-shot tạo bucket `mlflow` & user `mlflow_local` |
| `mlflow` | `docker/compose.ml.yml` | `512m` | `postgres`, `minio` | `GET http://localhost:5000/health` |
| `risk-app` | `docker/compose.app.yml` | `384m` | `postgres` (`mlflow`, `trino` tuỳ chọn) | `GET http://localhost:8086/healthz` |

### 7.3. Phân quyền tối thiểu (Least Privilege)
- **PostgreSQL**
  - `mlflow` (đã có sẵn ở `roles.psql`) chỉ toàn quyền trong database `mlflow`, không có quyền `CONNECT` vào database `sources`.
  - Tạo role mới `app_ro` (sinh mật khẩu ngẫu nhiên qua `make env-app` mà không xoay vòng secret cũ). Role chỉ có `CONNECT` trên `sources`, `USAGE` trên schema `warehouse` và `SELECT` trên `warehouse.*`. Không có quyền đọc schema `walmart` (nơi có `walmart.customers` chứa PII rõ).
- **MinIO**
  - Tạo bucket `mlflow` và user `mlflow_local` với policy `docker/ml/policies/mlflow.json` chỉ cho phép `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject`, `s3:ListBucket` trên `arn:aws:s3:::mlflow` và `arn:aws:s3:::mlflow/*`. Không đọc được `raw` (chứa PII) hay ghi vào `lakehouse`.
- **Trino** dùng `docker/query/trino/etc/rules.json`.
   Kiểm tra bằng truy vấn thực trên cả hai catalog và kiểm thử từ chối ghi, đọc Bronze. Không tự động mở rộng quyền nếu gặp lỗi.

<a id="governance"></a>
## 8. Airflow và DataHub

- DAG `airflow/dags/dp5_return_risk.py` có `max_active_runs=1`, `retries=1`, owner `data-platform`, tags, `ds`, pool và khóa driver theo §2. Preflight kiểm tra model, Gold, DP3 features và DP4 cùng scope, sau đó score và verify. Chạy độc lập cho ML run. Chỉ kích hoạt theo asset khi đủ mọi phụ thuộc. Giữ nguyên `batch_daily` và `make e2e`.
- Trong `datahub/lineage/model.py` và `jobs.py`, thêm cạnh từ facts, dimensions và features thực dùng đến prediction, từ prediction tới Warehouse và từ DP3 tới các bảng latest. Gắn nhãn với bước training/evaluation. Ghi model version, MLflow run và snapshot theo ledger completed. Kiểm tra lineage gián tiếp qua Gold về Silver.
- Bổ sung metadata cho các bảng mới trong `datahub/metadata/metadata.yml` gồm owner, domain, tier, glossary, mô tả và phân loại từng trường sau khi rà soát. Kiểm tra G1 trên môi trường trắng, có DDL nhưng chưa có ML run, đã publish, retry và ledger sai pin. Không bỏ qua lỗi lineage khi đã có publication.

<a id="roadmap"></a>
## 9. Lộ trình và tiêu chí nghiệm thu

Mỗi bước có test, tài liệu, `make lint`, `make test` và commit Conventional Commits theo phạm vi. Các lệnh mới ở §10 cần được thêm vào Makefile khi triển khai.

### M0 · ADR-0019 và hợp đồng

- [x] [ADR-0019](adr/0019-return-risk-mlops-and-app.md) chốt phạm vi, thời gian, khóa, recovery, role, port và cấu trúc dự kiến. Xin xác nhận theo §2 trước khi tạo thư mục cấp cao hoặc thêm service/dependency nặng.
- [x] [Pin trực tiếp](../docker/requirements-return-risk.txt) đã qua `make check-risk-pins` trên Python 3.11. Dùng LightGBM native contributions. Kiểm tra runtime và khóa dependency bắc cầu ở M2/M4.
- [x] Cập nhật `.env.example`, [data model và migration](data-model.md#return-risk-contract-m0). Kiểm tra SQLFluff, `make test-risk-ddl` và `make test-risk-iceberg` trên dữ liệu cô lập. Giữ 003 và luồng DP4 độc lập.

### M1A · Generator và Bronze

- [x] Hoàn thành §4.1–4.2 với [fixture ML](../generators/fixtures/ml.yaml) `a357ac39beb97a574d58`. Ba dataset cũ giữ nguyên ID và checksum. [Kiểm chứng M1A](generator-validation.md#m1a) ghi nhận 720/720 lần chạy lại giữ nguyên snapshot và ledger, 42.302 dòng Bronze khớp manifest trong môi trường cô lập.

### M1B · Dữ liệu huấn luyện

- [x] [Benchmark DP3](benchmarks/return-risk-dp3.md) đủ 7, 30, 60 và 120 ngày. Chốt fixture `a357ac39beb97a574d58` với 24.000 đơn trong 120 ngày, dùng lịch broadcast theo [ADR-0020](adr/0020-return-risk-backfill.md).
- [x] `make prepare-ml-fixture` chạy Bronze → Silver → Gold → DP3 → DP4. Đã xác minh D−1 từ D31, ba mốc nhãn và 6.000 đơn DP4 tháng 4. Hai lần chạy cho kết quả giống nhau, bảo toàn cả ba run cũ theo §2.

### M2A · Dataset point-in-time

- [x] [Contract 20 biến](../ml/contracts/features.yaml) và [dataset](../ml/dataset.py) đã đối chiếu sáu snapshot M1B. Test UTC, cold-start, dữ liệu tương lai, sai pin và fan-out đã qua. Manifest ghi split, mốc chốt, số đơn, prevalence và seed.

### M2B · MLflow và thí nghiệm

- [x] [Profile ml](../docker/compose.ml.yml) gồm MLflow, bootstrap MinIO và trainer độc lập. Đã kiểm tra quyền, PostgreSQL, lưu và đọc lại artifact qua proxy. [ADR-0021](adr/0021-risk-training.md) ghi cách chốt ngưỡng.
- [x] [Kết quả E0–E5](benchmarks/return-risk-ablation.md) và báo cáo offline theo version. Candidate LightGBM v1 đã kiểm tra tải lại, từ chối và rollback. Giữ nguyên candidate cho M3 và M4, chưa promote champion.

### M3 · Batch scoring và dữ liệu phục vụ

- [x] [DP5 và kết quả kiểm tra M3](benchmarks/return-risk-scoring.md). Replay full và incremental, xóa alias thử nghiệm khi đã pin, thử lỗi ở năm mốc, đối chiếu hai catalog Trino và queue OPEN. [ADR-0022](adr/0022-risk-candidate.md) tách bảng và ledger candidate cho tới khi đạt parity M4.

### M4 · Ứng dụng

[Ảnh giao diện, số đo và kết quả kiểm tra](benchmarks/return-risk-app.md) · [ADR-0023](adr/0023-risk-serving.md)

- [x] Dùng cùng candidate đã pin trong môi trường kiểm thử M3 và M4. Chỉ promote champion và công bố kết quả active sau khi kiểm tra vector và điểm batch/API đạt §10.

- [x] Tạo role `app_ro`, `docker/compose.app.yml`, `Dockerfile.app`, FastAPI trong `app/main.py`, `routers/`, `services/` và giao diện §6.
- [x] Test API, parity, cold-start, phân tách currency, thiếu dependency và truy cập dữ liệu khác run. Đo RAM, latency và lưu ảnh giao diện thực.

### M5 · Tích hợp và phát hành MVP

- [x] Hoàn thành §8, mở rộng DagBag và G1. Thêm workflow thủ công `.github/workflows/mlops-app.yml` với log JSON theo allowlist.
- [x] Cập nhật README, architecture, project overview, runbook và [kịch bản demo](return-risk-demo.md). Lưu [bằng chứng §11](benchmarks/return-risk-release.md) cho tag local `v0.10-return-risk-app`.

Ngày 23/12/2026, kiểm chứng trên volume local M1B–M4. Client `make e2e` hết
thời gian chờ ingest, tiếp tục đúng backfill bằng `make resume-e2e BACKFILL_ID=1`.
Cả hai replay không đổi ledger. G1 mặc định đạt trước và sau refresh với
streaming và CDC. Workflow từ volume trống chưa chạy trên GitHub.

### M6–M8 · Phạm vi sau MVP

| Mốc | Hạng mục | Bằng chứng hoàn thành |
|---|---|---|
| M6 · Monitoring | `dp6_model_monitoring` nối prediction với nhãn đã mature. Đề xuất `lh.gold.model_evaluation_daily` và `lh.gold.model_drift_daily`. Theo dõi freshness, missing, cold-start, PSI, phân phối điểm, Brier, PR-AUC, Lift@K và refund theo currency. | Sinh drift có kiểm soát theo SKU hoặc mùa vụ, kiểm tra cảnh báo và ghi quyết định retrain. Không tự promote. |
| M7 · Workflow | Schema `sources.app_ops` riêng gồm risk_cases, risk_actions, risk_case_history. Role ghi riêng. Vòng đời New → Under Review → Action Taken hoặc Dismissed → Resolved. | Phân công, ghi chú, lịch sử thao tác và test quyền. Giữ warehouse chỉ đọc với ứng dụng. Đo tác động can thiệp bằng thiết kế đối chứng riêng. |
| M8 · Streaming | Kafka → Flink validation/dedup → topic đơn hợp lệ → consumer scoring → dashboard. Chốt mapping ID, event time, freshness, late events và reconciliation với batch trong ADR. | Replay và duplicate không nhân đôi prediction, đo latency và parity với batch tại cùng snapshot. |

<a id="tests"></a>
## 10. Thực nghiệm và kiểm thử

### 10.1. Ablation và điều kiện chọn model

Cùng cohort test đã mature, seed định trước, cùng quy tắc xếp hạng và ngân sách K. Ghi rõ thay đổi so với đối chứng. Cố định thuật toán, preprocessing, hyperparameter và calibration khi đo tác động riêng của feature hoặc nhãn. Báo cáo kết quả kể cả khi khác kỳ vọng.

| ID | Thiết kế | So sánh |
|---|---|---|
| E0 | Business rule dựa trên lịch sử hoàn và qty, ngưỡng khóa trên validation | So với xếp hạng ngẫu nhiên |
| E1 | Chỉ dùng thông tin lúc đặt | Mốc tham chiếu cho feature |
| E2 | E1 + DP3 D−1, chưa calibration | Đo giá trị lịch sử so với E1 |
| E3 | E2 thêm đơn chưa mature ở training cutoff, gán NULL thành 0 | So với E2, báo cáo cả thay đổi cỡ mẫu và tỷ lệ dương |
| E4 | E2 cố ý dùng thông tin sau đặt, ghi rõ cột và cutoff | Minh họa leakage trên bản thử nghiệm cô lập |
| E5 | E2 + calibration tách riêng | Đo thay đổi Brier và calibration so với E2 |

E3/E4 chỉ chạy trong thí nghiệm, tuyệt đối không đăng ký champion. So sánh Logistic Regression và LightGBM trên dữ liệu sạch. Dùng prevalence train làm baseline xác suất. Mục tiêu ROC-AUC 0,72 ban đầu cần xác nhận trên validation nhiều seed. Chốt ngưỡng trước final test, ghi phiên bản protocol và không chỉnh theo test.

- Báo cáo ROC-AUC, PR-AUC, Brier, calibration curve và sai số hiệu chỉnh. Kiểm tra Brier tốt hơn baseline và hiệu quả từng channel.
- Báo cáo Precision@K, Recall@K, Lift@10% và Refund Value Capture@K theo currency. Chọn top K trong từng ngày đặt, tie-break theo order_key. Công bố mẫu số, số ngày và quy tắc khi ít hơn K đơn hoặc không có hoàn. Không dùng trạng thái OPEN ở cuối kỳ để lọc tập test.
- Chỉ promote ứng viên sạch đã vượt ngưỡng chốt, qua kiểm tra PII, provenance và parity. Nếu thất bại, giữ champion cũ hoặc báo chưa có model. Dùng cohort tương lai mới cho lần đánh giá độc lập tiếp theo.

### 10.2. Kiểm thử bắt buộc

| Tầng | Điều kiện đạt |
|---|---|
| Generator và Bronze | Ba baseline byte-identical, contract mới nhất quán, từ chối manifest giả, đối soát duplicate |
| ML | Biên UTC và horizon đúng, feature D−1, cột hậu nghiệm bị chặn, thêm sự kiện tương lai không đổi điểm cũ với cùng model |
| DP5 | Không cần label, không nhân đôi hoặc tạo snapshot/ledger thừa, phục hồi sau crash, không đổi run khác |
| API | `abs(batch_score - online_score) < 1e-6` trước làm tròn với cùng vector và artifact, kiểm tra cả vector từ dữ liệu thô |
| UI | Đơn đã hoàn sớm rời queue, phân tách tiền tệ, thiếu model/Trino vẫn đọc được kết quả đã lưu |
| Tích hợp | DagBag, G1, Trino, hai lần replay, regression `make e2e` và smoke demo trên môi trường sạch |

### 10.3. Các lệnh tích hợp

Máy mới dùng [workflow thủ công](../.github/workflows/mlops-app.yml) để chạy
regression trước fixture ML. Các lệnh dưới đây dành cho lần tạo v1 với đủ
chuỗi stream và CDC khi kiểm tra G1. Nếu đã có champion, xem
[runbook](runbook.md#m5) để kiểm chứng mà không huấn luyện lại.

```sh
make env-silver env-app env-ml build-generator build-batch up-batch
make prepare-ml-fixture
make up-ml smoke-ml
make test-ml dataset-ml
make train-ml ablation-ml verify-ml-model
make test-ml-rollback report-ml
make score-return-risk verify-return-risk
make up-candidate parity-app release-app
make verify-active app-stop-spark
make up-query check-active-trino smoke-app test-app-degraded
make m5-pause-demo
make env-orch build-orch test-dags up-risk-orch
make test-risk-dag check-risk-lineage
make m5-pause-orch
make env-gov build-gov up-gov
make gov-refresh gov-assert gov-idempotency
make m5-pause-gov
make up-core app-start-ml app-start-query up-app
```

<a id="release"></a>
## 11. Rủi ro và điều kiện phát hành

| Rủi ro cần chặn | Bằng chứng trước khi gắn tag |
|---|---|
| Leakage hoặc kết quả chỉ đúng trên một seed | Split manifest, kiểm tra cutoff, báo cáo E0–E5 và giới hạn của dữ liệu tổng hợp |
| Sai trạng thái hoặc tính trùng tiền | Đối soát đơn hoàn sớm, giá trị theo currency, FK và số dòng trước/sau join |
| Lệch model, snapshot hoặc ledger | Từ một đơn trên UI truy ngược được đúng MLflow run, feature vector, DP3 và Gold snapshot. Replay và recovery đều qua |
| Vượt ngân sách local | Bảng đo RAM, latency và thời gian pipeline. Nếu vượt mục tiêu, ghi nguyên nhân và cấu hình demo đã kiểm chứng |
| Regression Phase 0–9 | `make check`, `make test-dags`, `make e2e`, `make smoke-app` và `make gov-refresh gov-assert gov-idempotency` chạy theo từng profile, lưu bằng chứng và các giới hạn còn lại |
