# M5 · Kiểm chứng tích hợp Return Risk Guard

Mốc dữ liệu 30/04/2026 UTC, fixture tổng hợp `a357ac39beb97a574d58`.
Đợt kiểm tra local dùng lại volume M1B–M4. Các profile Airflow, DataHub
và demo chạy lần lượt. Workflow thủ công cho runner sạch chưa chạy trên GitHub.

## Bằng chứng từ các mốc trước

- [Tạo fixture và kiểm tra DP3](return-risk-dp3.md) và
  [split, cutoff, E0–E5, các seed bổ sung](return-risk-ablation.md).
  Chọn E5 cho demo xếp hạng. Cần xem cả hiệu chuẩn và kết quả theo kênh.
  Dữ liệu mô phỏng chưa chứng minh hiệu quả trên đơn thật.
- [Đối soát và khôi phục DP5](return-risk-scoring.md) ghi kết quả theo
  tiền tệ, khóa, số dòng và các điểm gián đoạn khi ghi hai hệ lưu trữ.
- [Parity, Trino, RAM và độ trễ](return-risk-app.md) gồm kiểm tra
  6.000 vector offline, 50 đơn qua HTTP và các chế độ thiếu dịch vụ.
  Dùng [kịch bản demo](../return-risk-demo.md) để truy vết từ UI.

## Airflow

Hai lượt `make test-risk-dag` mất lần lượt 190 và 167 giây theo đồng hồ
thực. Cả hai chạy preflight → score → verify trên candidate v1 đã có sẵn.
Không dùng run_duration từ CLI vì logical date ở tháng 4.

| Thuộc tính | Giá trị giữ nguyên |
|---|---|
| MLflow run | `fa0abe886c8b48999bd0330119395ed9` |
| Publication | `a2c2fcb91378f6a802ec7a6609b2844eba417381ef0329faca89db24407e263b` |
| Snapshot candidate | `8392015452723747789` |
| Snapshot active M4 | `8328855223464345008` |
| 6.000 đơn | 2.646 OPEN, 571 RETURNED, 2.783 CLOSED_NO_RETURN |
| Giá trị OPEN | 48.001,30 USD và 313.031.672,55 VND |

Backfill fixture orchestration thay đổi ledger Gold dùng chung. DP5 đọc
archive đã pin khi replay cùng run, ngày và phiên bản. Nếu export DP4
của chính run ML thay đổi, preflight dừng trước khi ghi.

## Hồi quy batch

`make check` đạt 375 test, bỏ qua DagBag trên host thiếu Airflow.
`make test-dags` trong image Airflow đạt 15 test. Các lượt dưới đây dùng
fixture `5f552019ee41c24af95f`, ngày 01–03/01/2026, theo thời gian tạo
và kết thúc backfill trong Airflow. Mỗi lượt đủ 3 controller thành công.

| Backfill | Thời gian | Kết quả |
|---|---:|---|
| 1 · ingest | 126 phút 02 giây | Hoàn tất sau khi nối lại |
| 2 · replay hội tụ | 76 phút 28 giây | Không đổi ledger |
| 3 · replay cuối | 66 phút 53 giây | Không đổi ledger |

`make e2e` hết 7.200 giây chờ ở lượt đầu. Airflow vẫn chạy. Dùng
`make resume-e2e BACKFILL_ID=1` để kiểm tra kết quả đúng backfill đó rồi
chạy hai lượt replay với các kiểm tra gốc. Mất baseline trước ingest của
client, nên không báo danh sách thay đổi riêng lượt 1. Hai replay đều có
đủ hash trước và sau của Silver, Gold, DP3 và Warehouse. Giữ nguyên
`batch_daily` và lệnh `make e2e`. Trên runner sạch, chạy batch trước ML.

Sau backfill, `make test-risk-dag` hoàn tất trong 157 giây. Kết quả
candidate và `make verify-active` đều giữ nguyên các giá trị ở trên.
`make check-risk-lineage` đọc được archive của cả training và scoring.

## DataHub

Lần đầu `make gov-refresh` ghi 124 cạnh, 56 dataset đích. G1 mặc định
báo thiếu hai bảng stream và hai bảng CDC. Kiểm tra theo cấu hình CI
`G1_ARGS=--optional-chains` đạt trước và sau refresh. Kiểm tra idempotency
giữ nguyên 67 dataset và 46 job, hash URN `06a154cc8133f21c`.

Để chạy G1 đầy đủ, đã dùng fixture stream-small `e7a188e49b1e4042ef15`
ngày 01/02/2026, đối chiếu 3.000 dòng Amazon và 3.300 dòng TikTok Shop
qua Flink và Bronze. Snapshot Debezium ban đầu cho 7.935 đơn Walmart,
không có khóa trùng, Silver khớp trạng thái mới nhất trong Bronze.
Batch guard trước và sau CDC khớp nhau. Không chạy kịch bản DML.

Sau khi có cả hai chuỗi, `make gov-refresh gov-assert gov-idempotency`
và `make gov-assert` lần nữa đều đạt, không dùng cờ bỏ qua. Cả 12 kiểm tra
G1 đạt, 134 cạnh nối tới 66 dataset đích. Sáu đích mỗi scope candidate và
active truy được về Silver. Tập đầu vào của cả hai bảng prediction khớp
hợp đồng. Không có drift metadata. Inventory giữ nguyên 79 dataset,
15 flow, 46 job, hash URN `6ce7cb80827dc8bc`.

## Demo local ngày 23/12/2026

Container ứng dụng được tạo lại, dùng dữ liệu và model đã phát hành.
Lần smoke đầu gặp HTTP 503 khi truy vấn snapshot ngay sau khi Trino bật.
Chạy `make check-active-trino` trước rồi `make smoke-app test-app-degraded`
và `make browser-app` với Chromium mới. Tất cả đạt. Không tăng timeout.

| Kiểm tra | Kết quả |
|---|---|
| Trino hai chiều | 6.000 đơn, 0 sai khác, 2.646 OPEN, 154 hoàn sớm |
| API và batch | 6.000 vector, 50 HTTP, sai lệch tối đa 0 |
| Mô phỏng đầu tiên | 3.687,6 ms gồm nạp model |
| p95 sau làm nóng | Queue 58,4 ms, tổng quan 79,4 ms, mô phỏng 83,9 ms |
| RAM sau smoke | App 175,9 MiB trên 384 MiB, MLflow 469,9 MiB |
| Tổng RAM container tại thời điểm đo | Khoảng 1,04 GiB khi trừ Trino, 2,74 GiB gồm Trino |

Số đo RAM là một mẫu sau smoke. Xem [phép đo M4](return-risk-app.md)
về tài nguyên và chế độ offline. Thời gian khởi động model thay đổi theo
tải máy. Phép đo p95 dùng 20 request tuần tự cho mỗi endpoint.
Đã chạy demo bằng container mới trên dữ liệu local. Chưa chạy lại toàn bộ
M0–M5 từ volume rỗng trên runner GitHub.
