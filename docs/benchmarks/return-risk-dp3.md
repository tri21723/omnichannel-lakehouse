# M1B · DP3 cho dữ liệu hoàn hàng

Ngày đo 22/12/2026 trên Docker Compose local qua WSL2. Giữ [cấu hình M1A](../../generators/fixtures/ml.yaml)
với run `a357ac39beb97a574d58`, 120 ngày từ 01/01 đến 30/04/2026, 200 đơn duy nhất
mỗi ngày trên 5 kênh. Lịch 120 ngày vừa giới hạn RAM và đủ cho warm-up, chia tập,
chờ nhãn và kiểm thử theo [§4.3](../return-risk-app-plan.md#fixture-calendar).

## Cách đo

```sh
make env-silver build-core build-generator build-batch up-batch
make benchmark-ml-fixture
make prepare-ml-fixture
make prepare-ml-fixture
```

- Spark 3.5.5, Iceberg 1.9.2, Lakekeeper và MinIO. Spark standalone, hai executor,
  mỗi executor 1 core và 1 GiB heap, 16 shuffle partitions, UTC. Container driver
  giới hạn 1.5 GiB. Mỗi cỡ lịch dùng container driver riêng, chạy tuần tự.
- Cố định toàn bộ 24.000 đơn Gold. Bốn lịch cùng bắt đầu từ 01/01, thay đổi số ngày
  chốt. Gold publication trong lần đo này là
  `b754ebbedfff91ae260e2b0d7bd2192a3e03e350b66f9c2c3207144d93a3a3b7`.
  ID phụ thuộc snapshot của môi trường. Các bảng thử nằm ở `lh.benchmark`.
- Đo từ lúc dựng feature sau khi đọc, kiểm tra và materialize đầu vào Gold.
  Cột tính gồm kiểm tra dữ liệu, đọc logical plan và checkpoint kết quả.
  Cột tổng tính thêm MERGE vào bảng mới, kiểm tra hash, so khớp dữ liệu và đếm
  data file Iceberg. Không tính thời gian khởi động, nạp Gold, kiểm tra parity,
  tạo nhãn hay DP4. RAM dùng `memory.peak` của cgroup driver từ lúc container
  khởi động đến khi hoàn thành ghi và đối chiếu, không bao gồm worker.
- Một lần đo mỗi cỡ lịch. Chạy lại với cùng dữ liệu có thể bỏ qua MERGE.
  Xem JSON trong `/runtime/ml/benchmarks/<run_id>-<days>.json` để đối chiếu
  từng snapshot, số byte và hash. Không suy ra tốc độ trên cluster khác.

## Kết quả

Trong các cặp số, customer đứng trước product. Kích thước plan là số dòng
`optimizedPlan().numberedTreeString()` trước checkpoint.

| Ngày | Tính (s) | Tổng (s) | RAM đỉnh (MiB) | Nút plan | Dòng | Data file |
|---:|---:|---:|---:|---:|---:|---:|
| 7 | 60,987 | 87,370 | 805,9 | 35 / 43 | 17.472 / 2.800 | 7 / 7 |
| 30 | 89,001 | 145,750 | 803,5 | 35 / 43 | 74.880 / 12.000 | 30 / 30 |
| 60 | 138,528 | 232,624 | 792,5 | 35 / 43 | 149.760 / 24.000 | 60 / 60 |
| 120 | 162,085 | 302,543 | 819,8 | 35 / 43 | 299.520 / 48.000 | 120 / 120 |

Mẫu 7 ngày khớp cách tính từng ngày của `build_features` dùng bởi `--all-dates`.
Hai phép `exceptAll` ngược chiều đều rỗng cho từng bảng, bao gồm cả khóa, hash
và cột audit. Lịch broadcast giữ số nút plan ổn định. Với 120 ngày, hai bảng
chiếm 45.934.115 byte trong 240 file. Cần đo lại nếu tăng số thực thể hoặc kéo
dài lịch vì số dòng trung gian vẫn tăng và file theo ngày còn nhỏ.

## Kiểm chứng fixture

Mốc đối chiếu của ba run cũ nằm trong `/runtime/ml/baseline.json`. Mỗi lần
chuẩn bị đọc lại các pin Bronze, kiểm tra 15 bảng Silver, 8 bảng Gold, 3 bảng DP3
và đối chiếu 8 bảng PostgreSQL với ledger trong DB. Các phép cộng tiền sử dụng
từng currency riêng. Xem [ADR-0020](../adr/0020-return-risk-backfill.md).

Môi trường ban đầu chưa có ledger. Đã dựng ba run tham chiếu theo cấu hình
đã khóa, lưu mốc trước khi thêm ML vào Silver, rồi chạy benchmark và hai lần
`make prepare-ml-fixture`. Cả hai lần báo cùng kết quả `fixture_verified`.

| Ngày chốt UTC | Đơn duy nhất | Đã mature | Chưa mature, nhãn NULL |
|---|---:|---:|---:|
| 12/03/2026 | 14.200 | 11.400 | 2.800 |
| 02/04/2026 | 18.400 | 15.600 | 2.800 |
| 30/04/2026 | 24.000 | 21.200 | 2.800 |

- Đủ 645 pin theo ngày và kênh. Không có quarantine. Số đơn Silver và Gold
  của ba run cũ lần lượt là 375, 15.000 và 300. Hash và tổng tiền theo currency
  khớp ở các phạm vi cũ. Không thiếu khóa customer hay product D−1 từ D31 đến D120.
- PostgreSQL có 6.000 đơn, 6.000 dòng hàng, 571 dòng hoàn trong cửa sổ nửa mở
  từ 01/04 00:00 đến 01/05 00:00 UTC. Dimensions có 2.496 khách hàng, 400 sản phẩm,
  100 người bán, 5 kênh và 134 ngày. Ngày hoàn có thể sau ngày đặt cuối cùng.
- Lần thứ hai chỉ chạy bước xác minh sau khi kiểm tra nguồn. Các ID không đổi
  (12 ký tự đầu) gồm Silver `0ec60fc5770d`, Gold `b754ebbedfff`, DP3 `0dae0258f552`
  và DP4 `ce846fda936c`. Thời gian trong bảng benchmark chỉ dành cho feature.
  Lần dựng đầy đủ còn phải xử lý các run cũ, ghi JDBC và đọc lại snapshot.
