# Ghi chú phần AI / Data Science (Nguyên)

Cập nhật: 07/12/2026 (lần 2, sau khi Nhật thêm `avg_load_before` và thứ tự trạm theo hình học). File này ghi lại những gì đã làm, cách chạy, kết quả, các quyết định thiết kế (để giải thích khi bảo vệ) và những việc còn chờ người khác.

## 1. Các file đã viết

| File | Nội dung |
|---|---|
| `src/ml/features/feature_engineering.py` | Đọc Gold (local hoặc MinIO), tạo đặc trưng thời gian, không gian, lịch sử; loại cột rò rỉ; làm sạch segment; chia train/test theo ngày; tính chỉ số đánh giá |
| `src/ml/training/train_passenger_model.py` | Mô hình 1: LightGBM dự báo khách **lên** và **xuống** mỗi lần xe ghé trạm, so với baseline |
| `src/ml/training/train_eta_model.py` | Mô hình 2: LightGBM dự báo thời gian chạy từng đoạn, hồi quy tuyến tính cho dwell time, đánh giá ETA cộng dồn theo chuyến |
| `src/ml/inference_service.py` | Lấy vị trí xe từ `live_bus_status`, định vị xe trên lộ trình, dự báo ETA và số khách cho các trạm phía trước, ghi vào `stop_predictions` cho API của Minh |
| `src/ml/evaluate_inference.py` | Kiểm tra đầu-cuối: chạy inference trên ảnh chụp vị trí xe trong quá khứ, so ETA với giờ thực tế chính chiếc xe đó ghé trạm |
| `results/ml_passenger_metrics.json`, `results/ml_eta_metrics.json`, `results/ml_inference_eval.json` | Số liệu đánh giá, dùng cho chương 4 |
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

# 3c. Kiểm tra đầu-cuối ETA của inference (6 ảnh chụp trong ngày test)
STORAGE_MODE=local python -m src.ml.evaluate_inference --date 2026-10-07

# 3b. Chạy thật khi Docker (Kafka + Spark Streaming + Postgres) đang chạy
python -m src.ml.inference_service --interval 30
```

Trên Windows PowerShell thay `STORAGE_MODE=local python ...` bằng:
`$env:STORAGE_MODE="local"; python ...`

## 3. Kết quả (dữ liệu thử 7 ngày × 6 chuyến, train 01–06/10, test 07/10, Gold bản 07/12)

### Mô hình 1: số khách mỗi lần xe ghé trạm

| Nhãn | Baseline (giờ cao điểm × loại trạm) | LightGBM |
|---|---|---|
| Khách lên | MAE 1,80 · R² 0,749 | MAE 1,80 · R² 0,749 |
| Khách xuống | MAE 2,66 · R² 0,026 | **MAE 2,17 · R² 0,271** |

Đặc trưng quan trọng nhất của khách lên là `stop_type` (38%) và `is_rush_hour` (36%), đúng 2 yếu tố simulator dùng để sinh số khách. Với khách xuống, `avg_load_before` (Nhật thêm ngày 07/12) chiếm 91% độ quan trọng; trước khi có cột này R² chỉ 0,17.

### Mô hình 2: ETA

| Thành phần | Kết quả |
|---|---|
| Thời gian chạy 1 đoạn: baseline (quãng đường / vận tốc trung vị) | MAE 15,6s · R² 0,841 |
| Thời gian chạy 1 đoạn: LightGBM | **MAE 7,9s · R² 0,988** |
| Dwell time = 8,2 + 1,24×lên + 1,24×xuống (giây) | MAE 1,2s · R² 0,963 |

**(a) ETA cộng dồn tính từ trạm đầu chuyến** (`train_eta_model`), dwell lấy từ số khách **dự báo**:

| Trạm phía trước | 1 | 3 | 5 | 10 | 20 | 30 |
|---|---|---|---|---|---|---|
| Thời gian thực tế TB | 2,3 ph | 5,2 ph | 8,1 ph | 15,8 ph | 30,0 ph | 42,6 ph |
| MAE | 11s | 16s | 21s | 34s | 63s | 72s |

**(b) Kiểm tra đầu-cuối inference** (`evaluate_inference`): 6 ảnh chụp trong ngày test, 169 xe đang chạy giữa đường. Cách này kiểm tra luôn bước định vị xe trên lộ trình.

| Trạm phía trước | 1 | 3 | 5 | 10 | 20 |
|---|---|---|---|---|---|
| Nội thành (lộ trình ≤ 40km), MAE | 12s | 11s | 15s | 18s | 25s |
| Liên tỉnh (> 40km), MAE | 465s | 116s | 162s | 186s | 334s |
| Liên tỉnh, trung vị | 48s | 25s | 31s | 63s | 60s |

Tuyến nội thành đạt mục tiêu MAE < 120s ở mọi khoảng cách. Tuyến liên tỉnh có vài đoạn rất dài (40–140km dọc đường) với ít dữ liệu nên vài xe lệch lớn, kéo MAE lên dù trung vị vẫn dưới 1 phút. Nên trình bày bảng tách 2 nhóm và biểu đồ sai số theo số trạm.

## 4. Các quyết định thiết kế (để trả lời khi bảo vệ)

1. **Loại cột rò rỉ nhãn (data leakage).** Gold passenger có `avg_boarding_per_visit`, `avg_alighting_per_visit`, `avg_passenger_load`, `avg_dwell_seconds`. Các cột này tính ra từ chính đáp án; đưa vào thì mô hình đạt R² = 1,0 nhưng vô nghĩa. Gold segment có `avg_speed_kmh`, `min_speed_kmh`, `congested_ratio`, đo trên chính đoạn cần dự báo nên lúc dự báo thật chưa có. Thay vào đó dùng **vận tốc trung bình của các chuyến trước trên cùng đoạn** (`hist_speed_seg`, `hist_speed_seg_rush`).
2. **Đặc trưng lịch sử chỉ dùng quá khứ.** Hàm `past_mean`: tổng tích lũy trừ giá trị hiện tại, chia cho số dòng trước đó.
3. **Chia train/test theo ngày, không chia ngẫu nhiên.** Train trên các ngày đầu, test trên ngày cuối, giống tình huống thật (học quá khứ, đoán tương lai).
4. **WAPE thay MAPE.** Nhiều trạm có 0 khách nên MAPE bị chia cho 0.
5. **LightGBM, objective `poisson` cho số khách.** Nhãn là số đếm không âm. LightGBM xử lý trực tiếp biến phân loại (loại trạm, quận), nhanh trên vài trăm nghìn dòng.
6. **Huấn luyện bằng pandas/LightGBM, không dùng Spark MLlib.** Spark đã gom 11,5 triệu bản tin GPS thành khoảng 580 nghìn dòng Gold, vừa bộ nhớ một máy. Spark lo phần dữ liệu lớn, mô hình chạy trên dữ liệu đã tổng hợp. Có thể nêu MLlib là hướng mở rộng khi dữ liệu tăng.
7. **Làm sạch segment.** Bỏ khoảng 1,1% đoạn có `stops_skipped ≠ 0` hoặc `is_sequential = 0` (cặp trạm không liền kề hoặc thứ tự ngược) hoặc vận tốc suy ra ngoài 2–90 km/h.
8. **Múi giờ.** pandas đọc timestamp Parquet theo UTC (lệch 7 tiếng). Luôn dùng cột `hour` / `day_of_week` có sẵn (giờ Việt Nam).
9. **ETA = Σ thời gian chạy + Σ dwell ở trạm trung gian.** Dwell lấy từ số khách mà Mô hình 1 dự báo, nên 2 mô hình nối với nhau. Dùng số khách dự báo thay vì thực tế chỉ làm ETA kém thêm khoảng 2–3s ở 30 trạm.
10. **Định vị xe trên lộ trình (inference).** Chiếu vị trí xe lên điểm gần nhất của `dim_paths`, so với vị trí các trạm trên lộ trình để biết trạm kế tiếp và **tỉ lệ quãng đường còn lại** của đoạn đang chạy. Thời gian đoạn đầu = dự báo cả đoạn × tỉ lệ còn lại. Không đưa khoảng cách "xe → trạm" vào mô hình, vì khi train chưa từng có tổ hợp "đoạn dài nhưng khoảng cách ngắn" nên mô hình cây dự báo sai. Bản ngày 06/12 làm theo cách cũ và lệch tới hàng nghìn giây ở trạm đầu tiên; bản 07/12 đã sửa.
11. **Thứ tự trạm theo hình học.** Giống Nhật: dùng vị trí trạm trên lộ trình (`stop_geo_order`), không dùng nhãn `StopOrder` của nguồn (có trạm lệch, 29 trạm lặp trong cùng lượt).
12. **Số khách trên xe khi dự báo nhiều trạm phía trước.** Trạm 1 dùng số khách hiện tại của xe; các trạm sau cập nhật tuần tự: tải mới = tải cũ + lên dự báo − xuống dự báo (khách xuống không vượt số khách đang có).
13. **Đoạn chưa từng có trong dữ liệu train** (vd tuyến 427 Sân bay – Vũng Tàu chỉ có 2 trạm, không sinh ra đoạn nào): mô hình cây không ngoại suy được, nên dùng quãng đường dọc lộ trình chia vận tốc trung vị theo giờ cao điểm.

## 5. Hạn chế: nói thẳng trong chương 4

- **Số khách là dữ liệu giả lập.** Simulator sinh khách lên bằng `randint(5,15)` nếu giờ cao điểm hoặc trạm Bến xe/Nhà chờ, ngược lại `randint(0,4)`. Vì vậy R² ≈ 0,75 là **trần lý thuyết**, và LightGBM chỉ bằng baseline. Kết luận đúng là: mô hình học lại được đúng luật sinh dữ liệu (thể hiện qua độ quan trọng đặc trưng), và hệ thống sẵn sàng cho dữ liệu thật (thẻ vé, camera đếm khách).
- **Khách xuống phụ thuộc số khách đang trên xe** (`randint(0, min(10, load))`). Đã có `avg_load_before`, R² tăng từ 0,17 lên 0,27. Phần còn lại là ngẫu nhiên đều của simulator, không dự báo thêm được.
- Ở đánh giá (a), số khách trên xe của trạm xuất phát lấy từ dữ liệu thật; khi chạy thật thì phải tự cộng dồn từ dự báo (mục 4.12), nên kết quả thật có thể kém hơn (a) một chút. Đánh giá (b) phản ánh đúng cách chạy thật.
- Tuyến liên tỉnh rất dài: sai số lớn (mục 3b). Hướng cải thiện: dữ liệu nhiều ngày hơn, đặc trưng vận tốc thời gian thực từ `silver/route_speed_window`.
- ETA tốt (R² 0,987) một phần vì vận tốc trong simulator chỉ phụ thuộc giờ cao điểm và một đoạn kẹt ngẫu nhiên mỗi chuyến.
- Ở trạm cuối tuyến, xe đang đứng sát trạm có thể cho ETA ≈ 0s. Đây là hành vi mong muốn: xe đang tới.

## 6. Việc còn chờ người khác

- **Nhật: xong (07/12).** Đã thêm `avg_load_before` (kiểm tra: tải trước + lên − xuống = tải sau, khớp 100%) và `stop_geo_order` / `is_sequential`. Số đoạn `stops_skipped < 0` giảm từ 3.402 còn 1.554 (0,3%, đúng như Nhật ghi trong `medallion_schema.md`), và code ML lọc bỏ chúng. 11/11 test của Nhật pass.
- **Minh:** `inference_service.py` ghi đúng schema `stop_predictions` hiện có (`stop_id, route_id, route_no, next_bus_eta_seconds, predicted_boarding, predicted_alighting, predicted_at`). Service xóa dự báo cũ hơn 1 giờ. API `/api/stops/{stop_id}/predictions` không cần sửa.
- **Mọi người:** chốt bộ dữ liệu chính thức (số ngày / số chuyến) để train lại mô hình lần cuối và lấy số cho báo cáo.

## 7. Dàn ý chương 4

1. Bài toán: dự báo khách lên/xuống, dự báo ETA; đầu vào là bảng Gold.
2. EDA: phân bố khách theo giờ (đỉnh 7h, 17h), theo loại trạm; phân bố thời gian chạy đoạn.
3. Feature engineering: 3 nhóm đặc trưng; rò rỉ dữ liệu và cách tránh (mục 4.1–4.2).
4. Mô hình 1: baseline với LightGBM, bảng chỉ số, độ quan trọng đặc trưng, phân tích trần R².
5. Mô hình 2: segment model, dwell model, ETA cộng dồn, biểu đồ sai số theo số trạm; kiểm tra đầu-cuối tách nội thành / liên tỉnh.
6. Triển khai: inference service → Postgres → API/Dashboard.
7. Hạn chế và hướng phát triển: dữ liệu thật, `load_before`, dùng `route_speed_window` từ streaming làm đặc trưng thời gian thực, Spark MLlib.
