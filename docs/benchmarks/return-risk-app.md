# M4 · Kiểm tra Return Risk Guard trên máy local

Fixture tổng hợp `a357ac39beb97a574d58`, kỳ kết thúc 30/04/2026 UTC.
LightGBM E5 v1, MLflow run `fa0abe886c8b48999bd0330119395ed9`.
Cùng [publication M3](return-risk-scoring.md), snapshot active
`8328855223464345008`. Hai lần release giữ nguyên ID và snapshot.

## Đối chiếu

- Dựng lại feature từ Warehouse và lịch sử D−1. So đủ 6.000 vector theo
  từng trường, hash và xác suất gốc bằng cùng hàm phục vụ với API.
  Gọi thêm HTTP cho 50 đơn lấy cách đều sau sắp xếp theo kênh và mã đơn.
  Sai lệch lớn nhất bằng 0 ở cả candidate và active. Ngưỡng bắt buộc dưới 1e-6.
- Trino so toàn bộ cột theo hai chiều trên hai catalog active. Không có
  khác biệt. Queue gồm 2.646 đơn, loại 154 đơn hoàn khi chưa đủ 14 ngày.
- Kiểm tra dataset không tồn tại, thiếu run_id, ba run cũ không có risk,
  role không được đọc Walmart hay dim_customer, từ chối ghi, yêu cầu chọn
  tiền khi sort theo exposure và kiểm tra đầu vào mô phỏng.
- Chromium kiểm tra đổi USD/VND, nhóm seller, phân trang, xem chi tiết,
  mô phỏng đơn cũ và D+1, đọc snapshot, chuyển sang dataset cũ và kiểm tra
  chiều rộng 390 px. Chạy khi tất cả dịch vụ khả dụng, khi tắt MLflow,
  tắt Trino, và tắt cả hai. Mất Trino chỉ ảnh hưởng tra cứu snapshot.
  Test riêng mô phỏng model thiếu và DP4 thay đổi, không sửa DB.

## Thời gian và bộ nhớ

Một lần đo HTTP nội bộ bằng `make smoke-app` sau khi khởi động container
active mới. Lần mô phỏng đầu gồm nạp thư viện và model mất 1.360,9 ms.
Sau khi làm nóng, đo 20 request tuần tự mỗi endpoint, p50 theo trung vị,
p95 lấy giá trị thứ 19 khi sắp xếp tăng. Không suy rộng ra tải đồng thời.

| Endpoint | p50 (ms) | p95 (ms) |
|---|---:|---:|
| Queue | 48,6 | 53,3 |
| Summary | 59,0 | 68,4 |
| Simulate | 57,2 | 63,1 |

Đo bằng docker stats qua `make app-memory`. Spark đã dừng. Cột cuối lấy
mức cao nhất quan sát của từng service trong tám mẫu lúc test tải model,
đọc dữ liệu và mô phỏng. Đơn vị MiB, không bao gồm container chạy test.

| Service | Chờ | Khi kiểm thử |
|---|---:|---:|
| risk-app | 37,47 | 143,3 |
| PostgreSQL | 354,5 | 359,9 |
| MinIO | 148,4 | 148,4 |
| Lakekeeper | 23,32 | 23,32 |
| MLflow | 406,7 | 406,7 |
| Trino | 1.733 | 1.736 |

Tổng mức cao nhất theo mẫu khoảng 2,75 GiB với Trino, dưới 3,3 GiB.
Không tính Trino là khoảng 1,06 GiB, dưới 1,6 GiB. Sau khi tắt Trino
đo được 1.031 MiB, tắt thêm MLflow còn 662 MiB. Các mẫu không thể loại
trừ đỉnh ngắn giữa hai lần đo.

## Ảnh Chromium 1440 × 960

![Control Tower](return-risk-tower.png)

![Return Risk Guard](return-risk-queue.png)

![What-If và đối chiếu mô hình](return-risk-proof.png)

Xem [runbook M4](../runbook.md#return-risk-app) để chạy lại.
