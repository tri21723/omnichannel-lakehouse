# ADR-0020 · Backfill local cho fixture return-risk

Đã chấp nhận cho M1B ngày 22/12/2026. Liên quan [ADR-0019](0019-return-risk-mlops-and-app.md).

## Bối cảnh

Fixture ML có 600 lát dữ liệu theo ngày UTC và kênh. Khởi động một Spark driver và
ghi lại toàn bộ Silver cho từng lát sẽ lặp lại nhiều công việc. Cách ghép DP3 theo
ngày bằng union cũng làm số nhánh của logical plan tăng theo chiều dài lịch.

## Quyết định

- Giới hạn đường backfill trong bốn run cố định. Dùng lại manifest, checksum, giới hạn
  staging, khóa driver và khóa ghi. Chỉ chèn bản ghi Walmart còn thiếu, đối soát toàn
  dòng trong cùng giao dịch. Lấy Walmart qua JDBC và bốn kênh còn lại qua JSONL.
- Ghi Bronze bằng một MERGE cho tập ngày còn thiếu của từng run, kênh, nguồn và bảng.
  Mỗi ngày vẫn có batch ID, thông tin nguồn, hash và pin riêng. Một snapshot có thể
  phục vụ nhiều ngày. Lỗi giữa chừng cho phép chạy lại phần chưa có completion.
- Silver đọc lại đúng snapshot, kiểm tra hash từng batch và đối chiếu quan hệ cha con
  trong phạm vi batch. Sau đó mới chọn bản ghi thắng trên toàn bộ dữ liệu như ADR-0008.
  Ghi ledger sau khi xác minh tất cả bảng. Dừng nếu fixture có quarantine hoặc pin đổi.
- Lấy ngày chốt từ một lịch broadcast tối đa 120 ngày. Tính cutoff, cửa sổ và khóa
  theo ngày ngay trong Spark, giữ ngày khi join và group. Đối chiếu hai chiều trên mẫu
  7 ngày với DP3 từng ngày, kể cả cột audit. Nhãn chỉ tính ở ba ngày chốt của ML.
- Giữ publication của từng run cũ. Lưu ID các archive trước khi thêm ML vào Silver.
  Dùng snapshot lịch sử và dữ liệu đã commit để đối chiếu theo run, currency và bảng.
  Chỉ ghi dấu xác minh sau khi đối chiếu PostgreSQL với ledger và kiểm tra D−1.

## Hệ quả

Cardinality trung gian có thể tăng theo tích số ngày và số đơn. Chỉ dùng cho
fixture local có kích thước đã đo. Benchmark ghi vào namespace riêng `lh.benchmark`.
Không đổi schema đã công bố hay đường chạy hằng ngày của Airflow. Giữ lịch sử snapshot
và archive trong suốt vòng đời fixture. Xem [kết quả M1B](../benchmarks/return-risk-dp3.md).
