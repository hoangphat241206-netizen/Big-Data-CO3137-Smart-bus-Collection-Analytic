# Ghi chú phần AI / Data Science (Nguyên)

Cập nhật: 06/12/2026. File này ghi lại những gì đã làm, cách chạy, kết quả, các quyết định thiết kế (để giải thích khi bảo vệ) và những việc còn chờ người khác.

## 1. Các file đã viết

| File | Nội dung |
|---|---|
| `src/ml/features/feature_engineering.py` | Đọc Gold (local hoặc MinIO), tạo đặc trưng thời gian, không gian, lịch sử; loại cột rò rỉ; làm sạch segment; chia train/test theo ngày; tính chỉ số đánh giá |
| `src/ml/training/train_passenger_model.py` | Mô hình 1: LightGBM dự báo khách **lên** và **xuống** mỗi lần xe ghé trạm, so với baseline |
| `src/ml/training/train_eta_model.py` | Mô hình 2: LightGBM dự báo thời gian chạy từng đoạn, hồi quy tuyến tính cho dwell time, đánh giá ETA cộng dồn theo chuyến |
| `src/ml/inference_service.py` | Lấy vị trí xe từ `live_bus_status`, dự báo ETA và số khách cho các trạm phía trước, ghi vào `stop_predictions` cho API của Minh |
| `results/ml_passenger_metrics.json`, `results/ml_eta_metrics.json` | Số liệu đánh giá, dùng cho chương 4 |
| `src/ml/artifacts/*.joblib` | Mô hình đã huấn luyện. Bản hiện tại train trên dữ liệu thử 7 ngày, nên train lại trên dữ liệu chính thức |

## 2. Cách chạy

Chạy từ thư mục gốc repo. Không cần Docker nếu dùng `STORAGE_MODE=local`.

```bash
# 0. Có dữ liệu Gold trước (phần của Phát + Nhật). Bản thử: 7 ngày x 6 chuyến (~1.2GB, ~5 phút)
python src/ingestion/bus_gps_simulator.py batch --days 7 --trips 6
STORAGE_MODE=local python -m src.processing.batch.spark_batch_etl
STORAGE_MODE=local python -m src.processing.batch.create_feature_store

# 1. Mô hình 1 (khách lên/xuống) - khoảng 1 phút
STORAGE_MODE=local python -m src.ml.training.train_passenger_model

# 2. Mô hình 2 (ETA) - chạy SAU mô hình 1, khoảng 2 phút
STORAGE_MODE=local python -m src.ml.training.train_eta_model

# 3a. Thử suy luận không cần Postgres: ảnh chụp vị trí xe lúc 7:30 từ Silver -> CSV
STORAGE_MODE=local python -m src.ml.inference_service --once --live-source silver --dry-run \
    --snapshot-time "2026-10-07 07:30"
#    kết quả: results/stop_predictions_preview.csv

# 3b. Chạy thật khi Docker (Kafka + Spark Streaming + Postgres) đang chạy
python -m src.ml.inference_service --interval 30
```

Trên Windows PowerShell thay `STORAGE_MODE=local python ...` bằng:
`$env:STORAGE_MODE="local"; python ...`

## 3. Kết quả (dữ liệu thử 7 ngày, train 01-06/10, test 07/10)

### Mô hình 1: số khách mỗi lần xe ghé trạm

| Nhãn | Baseline (giờ cao điểm × loại trạm) | LightGBM |
|---|---|---|
| Khách lên | MAE 1,80 · R² 0,749 | MAE 1,80 · R² 0,749 |
| Khách xuống | MAE 2,66 · R² 0,026 | MAE 2,39 · R² 0,167 |
| Khách xuống, *nếu Gold có `avg_load_before`* | | MAE 2,12 · R² 0,300 |

Đặc trưng quan trọng nhất của khách lên là `stop_type` (49%) và `is_rush_hour` (30%). Đây chính là 2 yếu tố simulator dùng để sinh số khách.

### Mô hình 2: ETA

| Thành phần | Kết quả |
|---|---|
| Thời gian chạy 1 đoạn: baseline (quãng đường / vận tốc trung vị) | MAE 15,6s · R² 0,841 |
| Thời gian chạy 1 đoạn: LightGBM | **MAE 7,9s · R² 0,987** |
| Dwell time = 8,2 + 1,24×lên + 1,24×xuống (giây) | MAE 1,2s · R² 0,963 |

ETA cộng dồn, khi dwell lấy từ số khách **dự báo** (đúng như lúc chạy thật):

| Trạm phía trước | 1 | 3 | 5 | 10 | 20 | 30 |
|---|---|---|---|---|---|---|
| Thời gian thực tế TB | 2,4 ph | 5,3 ph | 8,2 ph | 15,8 ph | 29,9 ph | 42,6 ph |
| MAE | 11s | 18s | 22s | 35s | 62s | 72s |

Sai số tăng dần theo số trạm vì sai số mỗi đoạn cộng dồn. Nên vẽ biểu đồ đường này trong báo cáo. Mục tiêu trong stub cũ là MAE < 120s; đạt được cả ở trạm thứ 30.

## 4. Các quyết định thiết kế (để trả lời khi bảo vệ)

1. **Loại cột rò rỉ nhãn (data leakage).** Gold passenger có `avg_boarding_per_visit`, `avg_alighting_per_visit`, `avg_passenger_load`, `avg_dwell_seconds`. Các cột này tính ra từ chính đáp án; đưa vào thì mô hình đạt R² = 1,0 nhưng vô nghĩa. Gold segment có `avg_speed_kmh`, `min_speed_kmh`, `congested_ratio`, đo trên chính đoạn cần dự báo nên lúc dự báo thật chưa có. Thay vào đó dùng **vận tốc trung bình của các chuyến trước trên cùng đoạn** (`hist_speed_seg`, `hist_speed_seg_rush`).
2. **Đặc trưng lịch sử chỉ dùng quá khứ.** Hàm `past_mean`: tổng tích lũy trừ giá trị hiện tại, chia cho số dòng trước đó.
3. **Chia train/test theo ngày, không chia ngẫu nhiên.** Train trên các ngày đầu, test trên ngày cuối, giống tình huống thật (học quá khứ, đoán tương lai).
4. **WAPE thay MAPE.** Nhiều trạm có 0 khách nên MAPE bị chia cho 0.
5. **LightGBM, objective `poisson` cho số khách.** Nhãn là số đếm không âm. LightGBM xử lý trực tiếp biến phân loại (loại trạm, quận), nhanh trên vài trăm nghìn dòng.
6. **Huấn luyện bằng pandas/LightGBM, không dùng Spark MLlib.** Spark đã gom 11,5 triệu bản tin GPS thành khoảng 580 nghìn dòng Gold, vừa bộ nhớ một máy. Spark lo phần dữ liệu lớn, mô hình chạy trên dữ liệu đã tổng hợp. Có thể nêu MLlib là hướng mở rộng khi dữ liệu tăng.
7. **Làm sạch segment.** Bỏ khoảng 1,9% đoạn có `stops_skipped ≠ 0` (cặp trạm không liền kề, kể cả thứ tự ngược) hoặc vận tốc suy ra ngoài 2–90 km/h.
8. **Múi giờ.** pandas đọc timestamp Parquet theo UTC (lệch 7 tiếng). Luôn dùng cột `hour` / `day_of_week` có sẵn (giờ Việt Nam).
9. **ETA = Σ thời gian chạy + Σ dwell ở trạm trung gian.** Dwell lấy từ số khách mà Mô hình 1 dự báo, nên 2 mô hình nối với nhau. Dùng số khách dự báo thay vì thực tế chỉ làm ETA kém thêm khoảng 3s ở 30 trạm.

## 5. Hạn chế: nói thẳng trong chương 4

- **Số khách là dữ liệu giả lập.** Simulator sinh khách lên bằng `randint(5,15)` nếu giờ cao điểm hoặc trạm Bến xe/Nhà chờ, ngược lại `randint(0,4)`. Vì vậy R² ≈ 0,75 là **trần lý thuyết**, và LightGBM chỉ bằng baseline. Kết luận đúng là: mô hình học lại được đúng luật sinh dữ liệu (thể hiện qua độ quan trọng đặc trưng), và hệ thống sẵn sàng cho dữ liệu thật (thẻ vé, camera đếm khách).
- **Khách xuống phụ thuộc số khách đang trên xe** (`randint(0, min(10, load))`). Chưa có `avg_load_before` trong Gold nên R² chỉ 0,17; có cột này thì lên 0,30.
- ETA tốt (R² 0,987) một phần vì vận tốc trong simulator chỉ phụ thuộc giờ cao điểm và một đoạn kẹt ngẫu nhiên mỗi chuyến.
- Ở trạm cuối tuyến, xe đang đứng sát trạm có thể cho ETA ≈ 0s. Đây là hành vi mong muốn: xe đang tới.

## 6. Việc còn chờ người khác

- **Nhật:**
  - thêm cột `avg_load_before` vào `gold_stop_passenger_features` (số khách trên xe trước khi tới trạm, lấy `passenger_load_after` của trạm trước trong cùng chuyến). Code ML tự nhận cột này khi có.
  - kiểm tra 3.402 đoạn `stops_skipped < 0` và 7.140 đoạn `> 0`. Có 29 trường hợp cùng `stop_id` lặp trong 1 lượt (`dim_stops`). Ví dụ chuyến `T_20261001_106_211_*`: đi từ trạm order 40 tới order 38.
- **Minh:** `inference_service.py` ghi đúng schema `stop_predictions` hiện có (`stop_id, route_id, route_no, next_bus_eta_seconds, predicted_boarding, predicted_alighting, predicted_at`). Service xóa dự báo cũ hơn 1 giờ. API `/api/stops/{stop_id}/predictions` không cần sửa.
- **Mọi người:** chốt bộ dữ liệu chính thức (số ngày / số chuyến) để train lại mô hình lần cuối và lấy số cho báo cáo.

## 7. Dàn ý chương 4

1. Bài toán: dự báo khách lên/xuống, dự báo ETA; đầu vào là bảng Gold.
2. EDA: phân bố khách theo giờ (đỉnh 7h, 17h), theo loại trạm; phân bố thời gian chạy đoạn.
3. Feature engineering: 3 nhóm đặc trưng; rò rỉ dữ liệu và cách tránh (mục 4.1–4.2).
4. Mô hình 1: baseline với LightGBM, bảng chỉ số, độ quan trọng đặc trưng, phân tích trần R².
5. Mô hình 2: segment model, dwell model, ETA cộng dồn, biểu đồ sai số theo số trạm.
6. Triển khai: inference service → Postgres → API/Dashboard.
7. Hạn chế và hướng phát triển: dữ liệu thật, `load_before`, dùng `route_speed_window` từ streaming làm đặc trưng thời gian thực, Spark MLlib.
