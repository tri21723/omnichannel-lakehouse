# ADR-0023 · Phục vụ Return Risk Guard trên máy local

M4 sử dụng FastAPI, psycopg2 và predictor Python 3.11 từ image khóa phiên bản
của M2. Chart.js 4.4.7 được kiểm tra SHA-256 khi build và phục vụ nội bộ.
Ứng dụng chạy bằng UID 65534 với filesystem chỉ đọc, giới hạn 384 MiB và
chỉ bind loopback. Không có xác thực ở tầng web. Không công khai cổng ra mạng.

## Đọc nhất quán và mô phỏng

Mỗi request đọc PostgreSQL qua `app_ro` trong một giao dịch read-only
REPEATABLE READ. Kiểm tra hash export DP4 và publication theo run. Khi
DP4 thay đổi, tạm ẩn risk và giữ Control Tower. Cả hai phạm vi candidate
và active dùng cùng code. Client không chọn được phạm vi qua HTTP.

Vector M3 chứa tỷ số đã xử lý. Khi đổi số lượng, tỷ số cũ không đủ
để tính lại chính xác cho mọi đơn, đặc biệt khi thiếu AOV. Công cụ
`prepare-app` kiểm tra các projection M3 rồi lấy riêng lịch sử D−1 theo
order_key. Nó ghi lịch sử, báo cáo và bundle theo publication ID vào
volume riêng. Container phục vụ chỉ đọc volume này, không mount runtime
Spark, kho báo cáo gốc, thông tin MLflow hay credential MinIO. Dùng
phiên bản và digest để nạp predictor. Khi mô phỏng D+1, lấy hai bản ghi
latest theo run, publication, ngày, channel và entity trong Warehouse.
Đây là kịch bản cho một đơn mẫu một sản phẩm, giữ nguyên đơn giá và giờ UTC.

## Phát hành

1. M3 giữ nguyên bảng candidate. API candidate phải khớp toàn bộ vector,
   xác suất chưa làm tròn và hash theo đơn bằng hàm phục vụ. Kiểm tra
   thêm tối thiểu 50 đơn qua HTTP trên fixture. Ghi bằng chứng theo publication.
2. Driver kiểm tra lại hai storage candidate, pin, báo cáo E5, kết quả
   quality gate, bằng chứng parity, digest và alias candidate. Chỉ sau đó
   dùng DDL M0 cho bảng active. Tái sử dụng payload đã kiểm tra và quy trình
   DP5. Giữ cùng publication ID với candidate và snapshot đích riêng.
3. Sau khi đối soát dữ liệu active, đặt alias champion và đọc lại. Nếu đọc
   lại thất bại, khôi phục alias cũ khi không có thay đổi đồng thời.
   Việc ghi registry và DB không nguyên tử. Nếu registry lỗi sau commit,
   giữ app ở candidate và chạy lại release với cùng pin. Không tự xóa dữ liệu.
   API luôn suy luận theo model đã ghi trên publication.

Giới hạn hiện tại là cache local và một driver được khóa. Bằng chứng file
được tin cậy trong môi trường Docker local, không dùng làm chữ ký phát hành
giữa các môi trường.
