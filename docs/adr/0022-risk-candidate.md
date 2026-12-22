# ADR-0022 · Chấm điểm candidate trước khi mở ứng dụng

Trạng thái đã chấp nhận trong M3.

M3 cần thử cả hai lần ghi thật. M4 mới có API để kiểm tra parity trước khi
promote. Vì vậy DP5 dùng cùng DDL của M0 với tiền tố `candidate_` cho bảng,
index và tham chiếu nội bộ. Job chỉ có quyền chọn phiên bản đã kiểm tra qua
báo cáo M2. Không có tùy chọn chuyển sang bảng chính thức trong M3.

Driver Spark đọc sáu snapshot theo run và ghi lịch sử Iceberg. Python 3.11
chạy predictor M2 trong tiến trình riêng trên driver. Cách này giữ nguyên
worker và tránh nạp thư viện ML vào PySpark. Giới hạn là phải chứa được
cửa sổ đơn, lịch sử 31 ngày và kết quả đối soát trong bộ nhớ driver. Đo lại
trước khi tăng quy mô ngoài fixture local.

Lưu model, SHA-256, pin huấn luyện và pin scoring riêng trong attempt.
Iceberg giữ lịch sử. PostgreSQL giữ một publication mỗi run và bằng chứng
trong cùng giao dịch. Sau lỗi, kiểm tra lại hai nơi trước khi hoàn tất
ledger cục bộ. Khác nội dung dưới cùng khóa phải dừng để lập revision.
M4 cần kiểm tra chính publication này và xác nhận DP4 còn khớp trước khi
phát hành sang các bảng chính thức và đặt alias champion.
