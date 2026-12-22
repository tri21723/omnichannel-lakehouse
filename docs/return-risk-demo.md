# Demo Return Risk Guard

Dùng fixture tổng hợp `a357ac39beb97a574d58` và ngày 30/04/2026 UTC.
Nếu chưa có publication, làm theo [runbook M4](runbook.md#return-risk-app)
trước khi bắt đầu. Máy có volume đã phát hành chỉ cần `make up-core up-app`.

1. **Tổng quan.** Mở [Control Tower](http://127.0.0.1:8086). Chọn dataset ML.
   Chuyển USD sang VND. So sánh doanh thu, refund quan sát và mẫu số mature.
   Thử phân nhóm theo seller và category. Chọn một run cũ để xem thông báo
   thiếu dự đoán rồi quay lại run ML.
2. **Ưu tiên kiểm tra.** Trong Return Risk Guard, đặt K bằng 100. Giải thích
   vì sao 154 đơn hoàn sớm không có trong 2.646 đơn đang mở. Chọn USD trước
   khi sắp theo giá trị kỳ vọng. Đổi thứ tự sang hạn gần nhất.
3. **Truy vết.** Bấm mã đơn, xem lịch sử D−1 và đóng góp theo margin. Mở
   thanh thông tin đầu trang để xem model version, MLflow run, publication
   và snapshot. Đối chiếu `GET /api/v1/provenance?run_id=a357ac39beb97a574d58`
   và phiên bản tương ứng trong `make report-ml MODEL_VERSION=1`.
4. **Mô phỏng.** Thử số lượng 4, giảm giá 20%. Chuyển giữa thời điểm đặt
   và đơn mới D+1. Kết quả có tính minh họa, không lưu đơn hoặc thay đổi
   điểm đã công bố. So E2 với E5 và giải thích nguy cơ leakage ở E4.
5. **Kiểm chứng.** Với Trino đã bật, nhấn Kiểm tra Trino. Khi tắt Trino
   vẫn đọc được pin và lịch sử đã chốt. Chạy `make smoke-app` để kiểm tra
   lại vector và xác suất. Nếu muốn xem lineage trong DataHub, chuyển
   profile theo [runbook M5](runbook.md#m5) rồi tìm `pred_order_return_risk`.
   Đi ngược từ Warehouse qua Gold về Silver. Nhãn chỉ nối vào job train_evaluate.

[Ảnh ba màn hình và thời gian phản hồi](benchmarks/return-risk-app.md)
