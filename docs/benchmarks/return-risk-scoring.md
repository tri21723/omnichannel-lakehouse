# M3 · Kết quả chấm điểm trên fixture M1B

Ngày chấm điểm UTC 2026-04-30, run `a357ac39beb97a574d58`, candidate
`omnichannel_return_risk` v1. Cửa sổ DP4 từ 01/04 đến hết 30/04.
Đây là dữ liệu tổng hợp phục vụ kiểm tra tích hợp. Các giá trị dưới đây
không đo hiệu quả dự báo ngoài mẫu.

| Kiểm tra | Kết quả |
|---|---:|
| Dự đoán và vector theo đơn | 6.000 mỗi bảng |
| Khách hàng cuối ngày | 2.496 |
| Sản phẩm cuối ngày | 400 |
| OPEN | 2.646 |
| RETURNED | 571 |
| Trong đó đã hoàn nhưng chưa mature | 154 |
| CLOSED_NO_RETURN | 2.783 |
| Sai khác hai chiều qua Trino | 0 |

| Phạm vi | USD | VND |
|---|---:|---:|
| Toàn bộ đơn | 110,484.16 | 711,334,207.19 |
| Chỉ OPEN | 48,001.30 | 313,031,672.55 |

Tính giá trị kỳ vọng tại lúc đặt bằng xác suất chưa làm tròn nhân số tiền
thuần của từng đơn, sau đó làm tròn đến hai chữ số. Tổng OPEN không phải
dự báo phần còn lại của kỳ.

## Bằng chứng chạy local

- `make test-risk-recovery` đã dừng bằng exception sau PREPARED, sau MERGE,
  trước và sau commit JDBC, sau VERIFIED. Alias probe bị xóa sau PREPARED.
  Driver tiếp tục từ attempt cũ sau khi sửa xử lý null và khóa join item.
  PostgreSQL rollback lần ghi thử và lần chạy sau commit đọc lại state.
- `make score-return-risk RISK_MODE=full` tính lại độc lập từ Gold và DP3,
  đối chiếu cả bốn bảng với bằng chứng trong PostgreSQL. Chế độ incremental
  kiểm tra lại publication. `make verify-return-risk` kiểm tra cả hai storage.
- `make check-risk-trino` so toàn bộ cột theo DDL với EXCEPT ALL hai chiều
  và kiểm tra OPEN với sự kiện hoàn. `make smoke-query` đạt 20 kiểm tra.
- Snapshot Iceberg `8392015452723747789`.
  Publication `a2c2fcb91378f6a802ec7a6609b2844eba417381ef0329faca89db24407e263b`.
  SHA-256 ledger `f19ca16ec8408af82e20b9ce4a2ff0c07c08238fd8931b54e577cb8b455029de`.
  Các ID phụ thuộc môi trường. Xem [runbook](../runbook.md#dp5) để chạy lại.
