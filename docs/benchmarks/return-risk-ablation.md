# M2 · Dự đoán đơn có hoàn trong 14 ngày

Ngày 22/12/2026, fixture mô phỏng `a357ac39beb97a574d58`. Với ngân sách 20 đơn/ngày,
candidate v1 tìm được **116 trên 370 đơn có hoàn** trong 280 lượt kiểm tra. Quy tắc
nghiệp vụ tìm được 82 đơn. Đây là phép đo xếp hạng trên dữ liệu lịch sử. Không có
thí nghiệm can thiệp để ước lượng số tiền thực sự tiết kiệm.

## Tái lập và truy vết

Dùng [ADR-0021](../adr/0021-risk-training.md) và [protocol m2-v1](../../ml/contracts/protocol.json).
Sau khi có [fixture M1B](return-risk-dp3.md), chạy tuần tự từ thư mục gốc.

```sh
make env-ml up-ml smoke-ml
make test-ml dataset-ml
make train-ml ablation-ml verify-ml-model
make report-ml MODEL_VERSION=1
```

Lệnh train tạo run mới. Lệnh ablation đăng ký một phiên bản cho run đã chọn.
Để xem lại kết quả hiện có, dùng riêng lệnh report. ID có thể khác khi chạy mới.

- MLflow `omnichannel_return_risk`, alias `candidate`, version 1, run
  `fa0abe886c8b48999bd0330119395ed9`, mã huấn luyện `6d21bbf`.
- SHA-256 của bundle `0e7e7eec99009f68660873a555cb4c8737b7b309548066554cb936cb8fb0600f`.
- Gold `b754ebbedfff91ae260e2b0d7bd2192a3e03e350b66f9c2c3207144d93a3a3b7`.
- DP3 `0dae0258f552a080977de51ddfe24d9a6cdc74b8d30444e3391920ddcfefd94e`.
- Sáu snapshot, hash của từng tệp, chính sách theo ngày, split, môi trường và seed nằm trong
  `decision.json`. Báo cáo chi tiết ở `report.json`, có bản lưu tại `/reports/versions/1`
  trên volume `risk-reports`. Python 3.11, LightGBM 4.7.0, scikit-learn 1.9.1, MLflow 3.18.0.

## Cohort và cách chọn

Tất cả ngày tính theo UTC năm 2026, gồm hai đầu. Lấy lịch sử cuối ngày D−1 theo
run, kênh và khóa thực thể. 30 ngày đầu dùng để tích lũy lịch sử. Đơn có nhãn khi
`order_ts + 14 ngày` nhỏ hơn 00:00 UTC sau ngày chốt. Hoàn đúng hạn vẫn được tính.

| Tập | Ngày đặt | Chốt cuối ngày | Đơn | Đơn hoàn | Tỷ lệ |
|---|---|---|---:|---:|---:|
| Train | 31/01–26/02 | 12/03 | 5.400 | 676 | 12,52% |
| Chỉ thêm ở E3 | 27/02–12/03 | 12/03 | 2.800 | Chưa đủ hạn | NULL |
| Validation | 13/03–16/03 | 02/04 | 800 | 95 | 11,88% |
| Calibration | 17/03–19/03 | 02/04 | 600 | 63 | 10,50% |
| Test | 03/04–16/04 | 30/04 | 2.800 | 370 | 13,21% |

Ngày 20/03–02/04 là khoảng chờ nhãn. Đơn từ 17/04 trở đi chưa đủ hạn. Không lọc
theo trạng thái OPEN cuối kỳ. Median theo kênh và tiền tệ, từ điển category và
chuẩn hóa chỉ fit trên train sạch. Với E3, dùng cùng cách fit encoder và scaler
trên tập mở rộng và giữ median train gốc. Tỷ lệ dương giảm còn 676/8.200 = 8,24%.

| ROC-AUC validation | Seed 42 | Seed 73 | Seed 101 | Trung bình |
|---|---:|---:|---:|---:|
| Logistic Regression | 0,70953 | 0,70953 | 0,70953 | 0,70953 |
| LightGBM | 0,71152 | 0,71277 | 0,71286 | 0,71239 |

LightGBM thắng sát nút. Trung bình validation vẫn dưới mục tiêu 0,72. Ba seed
thay đổi huấn luyện trên cùng fixture, không đại diện cho ba quần thể độc lập.
Giữ seed triển khai 42, 100 cây, 12 lá, learning rate 0,04, min_child_samples 45,
lambda 2, subsample 0,9 mỗi vòng. Fit sigmoid trên margin ở calibration.
Các ngưỡng được ghi trước khi tính điểm test. Chưa đổi alias champion.

## Kết quả test

Xếp giảm dần theo xác suất, hòa điểm thì lấy `order_key` tăng dần. Chọn tối đa
20 đơn trên tất cả kênh mỗi ngày, trong 14 ngày có đúng 200 đơn/ngày. Precision
chia cho 280, recall chia cho 370, lift chia precision cho 370/2.800. Ngày ít đơn
lấy tất cả. Mẫu số bằng 0 cho kết quả NULL. PR-AUC dùng average precision.

| Thiết kế | ROC-AUC | PR-AUC | Brier | ECE | Trúng | Precision | Recall | Lift@10% |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Xác suất cố định theo train | 0,5000 | 0,1321 | 0,11473 | 0,00696 | 49 | 17,50% | 13,24% | 1,32 |
| Xếp ngẫu nhiên seed 42 | 0,5498 | 0,1494 | 0,32370 | 0,38102 | 38 | 13,57% | 10,27% | 1,03 |
| E0 · Rule | 0,6702 | 0,2303 | 0,11139 | 0,03123 | 82 | 29,29% | 22,16% | 2,22 |
| E1 · Lúc đặt | 0,7034 | 0,2656 | 0,10690 | 0,01235 | 91 | 32,50% | 24,59% | 2,46 |
| E2 · Thêm lịch sử | 0,7474 | 0,3238 | 0,10368 | 0,02298 | 116 | 41,43% | 31,35% | 3,14 |
| E3 · Gán NULL thành 0 | 0,7415 | 0,3143 | 0,10981 | 0,06225 | 109 | 38,93% | 29,46% | 2,95 |
| E4 · Leakage, cấm phát hành | 0,8722 | 0,7298 | 0,05736 | 0,01650 | 210 | 75,00% | 56,76% | 5,68 |
| E5 · Sigmoid | 0,7474 | 0,3238 | 0,10656 | 0,04159 | 116 | 41,43% | 31,35% | 3,14 |

E0 chọn ngưỡng số lượng 3 trên validation trong tập 2, 3, 4. E1 dùng 8 biến lúc đặt.
E2 thêm 12 biến D−1 và tương tác với lịch sử. E3 thay đổi cả cỡ mẫu lẫn nhãn.
E4 thêm cờ `first_return_ts <= order_ts + 7 ngày` từ nhãn cùng mốc chốt của tập.
Biến này chỉ biết sau khi đặt. E3 và E4 chỉ phục vụ đối chứng, không lưu model.
E5 dùng nguyên model E2. Điểm ngẫu nhiên là một lần rút đều, có lift kỳ vọng 1.
Thứ hạng của xác suất cố định chỉ phản ánh quy tắc phá hòa.

| Thu hồi giá trị hoàn trong top K | USD | VND |
|---|---:|---:|
| E0 | 20,78% | 20,09% |
| E1 | 27,65% | 7,68% |
| E2 | 31,05% | 19,15% |
| E3 | 31,74% | 14,95% |
| E4 | 58,20% | 39,86% |
| E5 | 31,05% | 19,15% |

E5 bao phủ 20.904,52/67.331,22 USD và 74.317.500/388.047.250 VND. Với VND, tỷ lệ
thấp hơn E0. Không quy đổi hay cộng chéo tiền tệ.

## Kiểm tra theo kênh và calibration

| E5 | Hoàn / 560 đơn | ROC-AUC | PR-AUC | Brier | Brier baseline | ECE |
|---|---:|---:|---:|---:|---:|---:|
| Amazon | 76 | 0,8201 | 0,4098 | 0,10115 | 0,11741 | 0,05921 |
| Lazada | 65 | 0,7182 | 0,2217 | 0,09837 | 0,10268 | 0,03435 |
| Shopee | 100 | 0,7683 | 0,4129 | 0,13851 | 0,14953 | 0,06881 |
| TikTok Shop | 53 | 0,5864 | 0,1582 | 0,08464 | 0,08662 | 0,00285 |
| Walmart | 76 | 0,7466 | 0,3137 | 0,11012 | 0,11741 | 0,04402 |

ECE là trung bình có trọng số theo số đơn của sai lệch tuyệt đối trên 10 khoảng
xác suất rộng 0,1. Đường calibration E5 có bốn khoảng không rỗng.

| Khoảng | Đơn | Dự báo trung bình | Tỷ lệ hoàn |
|---|---:|---:|---:|
| [0,0 – 0,1) | 1.621 | 7,27% | 5,86% |
| [0,1 – 0,2) | 1.016 | 13,64% | 19,69% |
| [0,2 – 0,3) | 119 | 23,54% | 47,90% |
| [0,3 – 0,4) | 44 | 33,76% | 40,91% |

**Quyết định**. E5 vượt ba ngưỡng test đã chốt (ROC-AUC ≥ 0,72, Brier dưới
baseline, lift ≥ 1,25). Sigmoid giữ thứ hạng nhưng làm Brier và ECE xấu hơn E2.
Chỉ có 63 ca dương để fit sigmoid. Khả năng phân biệt trên TikTok Shop còn yếu.
Không chọn lại theo test. Muốn đánh giá thay đổi phải dùng cohort tương lai mới.

Fixture chỉ có một dòng hàng mỗi đơn, hoàn toàn phần và tín hiệu rủi ro mô phỏng.
Không suy luận nhân quả từ đóng góp trên margin. Vòng tải lại MLflow khớp 100 đơn
validation với sai số tối đa 0. Việc đối chiếu DP5 và API thật còn ở M3–M4.
