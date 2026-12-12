# Ghi chú phần AI / Data Science (Nguyên)

Cập nhật: 12/12/2026 (lần 3, train trên **bộ dữ liệu chính thức** của Phát: `--days 10 --trips 30`). File này ghi lại những gì đã làm, cách chạy, kết quả, các quyết định thiết kế (để giải thích khi bảo vệ) và những việc còn chờ người khác.

## 1. Các file đã viết

| File | Nội dung |
|---|---|
| `src/ml/features/feature_engineering.py` | Đọc Gold (local hoặc MinIO), tạo đặc trưng thời gian, không gian, lịch sử; loại cột rò rỉ; làm sạch segment; chia train/test theo ngày; tính chỉ số đánh giá |
| `src/ml/training/train_passenger_model.py` | Mô hình 1: LightGBM dự báo khách **lên** và **xuống** mỗi lần xe ghé trạm, so với baseline |
| `src/ml/training/train_eta_model.py` | Mô hình 2: LightGBM dự báo thời gian chạy từng đoạn, hồi quy tuyến tính cho dwell time, đánh giá ETA cộng dồn theo chuyến |
| `src/ml/inference_service.py` | Lấy vị trí xe từ `live_bus_status`, định vị xe trên lộ trình, dự báo ETA và số khách cho các trạm phía trước, ghi vào `stop_predictions` cho API của Minh |
| `src/ml/artifacts_io.py` | Lưu / nạp mô hình dạng không phụ thuộc phiên bản pandas, sklearn |
| `src/ml/evaluate_inference.py` | Kiểm tra đầu-cuối: chạy inference trên ảnh chụp vị trí xe trong quá khứ, so ETA với giờ thực tế chính chiếc xe đó ghé trạm |
| `results/ml_passenger_metrics.json`, `results/ml_eta_metrics.json`, `results/ml_inference_eval.json` | Số liệu đánh giá, dùng cho chương 4 |
| `src/ml/artifacts/*.joblib` | Mô hình đã huấn luyện trên bộ dữ liệu chính thức (12/12/2026) |

## 2. Cách chạy

Chạy từ thư mục gốc repo. Không cần Docker nếu dùng `STORAGE_MODE=local`.

```bash
# 0. Có dữ liệu trước. Bộ chính thức: Phát chạy 1 lần rồi chia sẻ thư mục data/lake/
#    (gold/features, silver/stop_visits, silver/fact_bus_gps). Simulator chưa đặt seed nên
#    KHÔNG tự chạy lại simulator, nếu không số liệu sẽ lệch với chương 3.
#    Tự tạo bản thử nhỏ (nếu cần): simulator batch --days 7 --trips 6, rồi spark_batch_etl
#    và create_feature_store với STORAGE_MODE=local.

# 1. Mô hình 1 (khách lên/xuống) - khoảng 2,5 phút trên bộ chính thức, cần ~4GB RAM
STORAGE_MODE=local python -m src.ml.training.train_passenger_model

# 2. Mô hình 2 (ETA) - chạy SAU mô hình 1, khoảng 3 phút
STORAGE_MODE=local python -m src.ml.training.train_eta_model

# 3a. Thử suy luận không cần Postgres: ảnh chụp vị trí xe lúc 7:30 từ Silver -> CSV
STORAGE_MODE=local python -m src.ml.inference_service --once --live-source silver --dry-run \
    --snapshot-time "2026-10-12 17:30"
#    kết quả: results/stop_predictions_preview.csv

# 3c. Kiểm tra đầu-cuối ETA của inference (6 ảnh chụp trong ngày test)
STORAGE_MODE=local python -m src.ml.evaluate_inference --date 2026-10-12

# 3b. Chạy thật khi Docker (Kafka + Spark Streaming + Postgres) đang chạy
python -m src.ml.inference_service --interval 30
```

Trên Windows PowerShell thay `STORAGE_MODE=local python ...` bằng:
`$env:STORAGE_MODE="local"; python ...`

## 3. Kết quả (bộ dữ liệu chính thức)

Bộ dữ liệu: simulator `--days 10 --trips 30` (Phát chạy, khoảng 10GB CSV). Sau Spark: 94,9 triệu bản tin GPS (Silver), 5,0 triệu lần dừng trạm, Gold passenger 2,65 triệu dòng, Gold segment 4,88 triệu đoạn. Dữ liệu trải từ 01/10 đến 12/10 (12 ngày đầy đủ; ngày 13/10 chỉ có vài chuyến chạy qua nửa đêm).
Chia train/test theo ngày: **train 01–10/10, test 11–13/10**.

### Mô hình 1: số khách mỗi lần xe ghé trạm

| Nhãn | Baseline (giờ cao điểm × loại trạm) | LightGBM |
|---|---|---|
| Khách lên | MAE 1,52 · R² 0,766 | **MAE 1,38 · R² 0,806** |
| Khách xuống | MAE 2,06 · R² 0,045 | **MAE 1,61 · R² 0,338** |

- Khách lên: `stop_type` 40%, `is_rush_hour` 27%, `hist_boarding_stop` 19% độ quan trọng. Khác bản thử 7 ngày (LightGBM chỉ hòa baseline): với 30 chuyến/ngày mỗi khung giờ có nhiều lần ghé nên nhãn trung bình bớt nhiễu. Ngoài ra các giờ chỉ cao điểm một nửa (8:00–8:30, 16:30–17:00, 18:00–18:30) bị baseline xếp trọn vào một nhóm, còn mô hình phân biệt được nhờ `hour_sin/cos`.
- Khách xuống: `avg_load_before` chiếm 88% độ quan trọng.

### Mô hình 2: ETA

| Thành phần | Kết quả |
|---|---|
| Thời gian chạy 1 đoạn: baseline (quãng đường / vận tốc trung vị) | MAE 16,2s · R² 0,867 |
| Thời gian chạy 1 đoạn: LightGBM | **MAE 8,5s · R² 0,979** |
| Dwell time = 8,2 + 1,24×lên + 1,24×xuống (giây) | MAE 1,2s · R² 0,964 |

**(a) ETA cộng dồn tính từ trạm đầu chuyến** (`train_eta_model`, khoảng 15.000 chuyến test), dwell lấy từ số khách **dự báo**:

| Trạm phía trước | 1 | 3 | 5 | 10 | 20 | 30 |
|---|---|---|---|---|---|---|
| Thời gian thực tế TB | 2,6 ph | 5,5 ph | 8,5 ph | 15,8 ph | 29,8 ph | 44,0 ph |
| MAE | 11s | 18s | 23s | 36s | 68s | 81s |

**(b) Kiểm tra đầu-cuối inference** (`evaluate_inference`, ngày 12/10): 6 ảnh chụp trong ngày (7:30, 10:00, 12:00, 15:00, 17:30, 19:00), khoảng 4.200 xe đang chạy giữa đường, 86.400 cặp (xe, trạm). Kiểm tra luôn bước định vị xe trên lộ trình. Trước mỗi ảnh chụp, service được "chạy trước" ở t−8 và t−4 phút để có vị trí trước của từng chuyến, giống khi service chạy liên tục. Định vị sai (xe thực ra đã qua trạm): 0,3%.

| Trạm phía trước | 1 | 3 | 5 | 10 | 20 | 30 |
|---|---|---|---|---|---|---|
| Nội thành (≤ 40km): MAE | 34s | 50s | 64s | 88s | 120s | 169s |
| Nội thành: trung vị | 10s | 15s | 20s | 29s | 46s | 55s |
| Liên tỉnh (> 40km): MAE | 533s | 314s | 309s | 416s | 697s | 876s |
| Liên tỉnh: trung vị | 31s | 28s | 35s | 64s | 99s | 122s |

Phần lớn xe có sai số nhỏ (trung vị nội thành dưới 1 phút ở 30 trạm), nhưng có một nhóm nhỏ lệch rất lớn: **5% cặp có sai số lớn nhất chiếm 54% tổng sai số**. Nguyên nhân xem mục 5. Nên trình bày cả MAE lẫn trung vị, và tách nội thành / liên tỉnh.

## 4. Các quyết định thiết kế (để trả lời khi bảo vệ)

1. **Loại cột rò rỉ nhãn (data leakage).** Gold passenger có `avg_boarding_per_visit`, `avg_alighting_per_visit`, `avg_passenger_load`, `avg_dwell_seconds`. Các cột này tính ra từ chính đáp án; đưa vào thì mô hình đạt R² = 1,0 nhưng vô nghĩa. Gold segment có `avg_speed_kmh`, `min_speed_kmh`, `congested_ratio`, đo trên chính đoạn cần dự báo nên lúc dự báo thật chưa có. Thay vào đó dùng **vận tốc trung bình của các chuyến trước trên cùng đoạn** (`hist_speed_seg`, `hist_speed_seg_rush`).
2. **Đặc trưng lịch sử chỉ dùng quá khứ.** Hàm `past_mean`: tổng tích lũy trừ giá trị hiện tại, chia cho số dòng trước đó.
3. **Chia train/test theo ngày, không chia ngẫu nhiên.** Train trên các ngày đầu, test trên ngày cuối, giống tình huống thật (học quá khứ, đoán tương lai).
4. **WAPE thay MAPE.** Nhiều trạm có 0 khách nên MAPE bị chia cho 0.
5. **LightGBM, objective `poisson` cho số khách.** Nhãn là số đếm không âm. LightGBM xử lý trực tiếp biến phân loại (loại trạm, quận), nhanh trên vài trăm nghìn dòng.
6. **Huấn luyện bằng pandas/LightGBM, không dùng Spark MLlib.** Spark đã gom 94,9 triệu bản tin GPS thành khoảng 4,9 triệu đoạn và 2,6 triệu dòng khách theo giờ ở Gold; chỉ đọc các cột cần thiết thì vừa bộ nhớ một máy (~4GB). Spark lo phần dữ liệu lớn, mô hình chạy trên dữ liệu đã tổng hợp. Có thể nêu MLlib là hướng mở rộng khi dữ liệu tăng.
7. **Làm sạch segment.** Bỏ khoảng 1,1% đoạn có `stops_skipped ≠ 0` hoặc `is_sequential = 0` (cặp trạm không liền kề hoặc thứ tự ngược), vận tốc suy ra > 90 km/h hoặc thời gian > 3 giờ. **Không** đặt ngưỡng vận tốc dưới: `distance_m` là khoảng cách đường chim bay, có đoạn 1km chim bay nhưng xe phải đi vòng 16km, nên "vận tốc" tính ra rất thấp mà dữ liệu vẫn đúng. Các bản trước lọc < 2 km/h đã bỏ nhầm các đoạn này.
8. **Múi giờ.** pandas đọc timestamp Parquet theo UTC (lệch 7 tiếng). Luôn dùng cột `hour` / `day_of_week` có sẵn (giờ Việt Nam).
9. **ETA = Σ thời gian chạy + Σ dwell ở trạm trung gian.** Dwell lấy từ số khách mà Mô hình 1 dự báo, nên 2 mô hình nối với nhau. Dùng số khách dự báo thay vì thực tế chỉ làm ETA kém thêm khoảng 2–3s ở 30 trạm.
10. **Định vị xe trên lộ trình (inference).** Chiếu vị trí xe lên điểm gần nhất của `dim_paths`, so với vị trí các trạm trên lộ trình để biết trạm kế tiếp và **tỉ lệ quãng đường còn lại** của đoạn đang chạy. Thời gian đoạn đầu = dự báo cả đoạn × tỉ lệ còn lại. Không đưa khoảng cách "xe → trạm" vào mô hình, vì khi train chưa từng có tổ hợp "đoạn dài nhưng khoảng cách ngắn" nên mô hình cây dự báo sai. Bản ngày 06/12 làm theo cách cũ và lệch tới hàng nghìn giây ở trạm đầu tiên; bản 07/12 đã sửa.
11. **Thứ tự trạm theo hình học.** Giống Nhật: dùng vị trí trạm trên lộ trình (`stop_geo_order`), không dùng nhãn `StopOrder` của nguồn (có trạm lệch, 29 trạm lặp trong cùng lượt).
12. **Số khách trên xe khi dự báo nhiều trạm phía trước.** Trạm 1 dùng số khách hiện tại của xe; các trạm sau cập nhật tuần tự: tải mới = tải cũ + lên dự báo − xuống dự báo (khách xuống không vượt số khách đang có).
13. **Đoạn chưa từng có trong dữ liệu train** (vd tuyến 427 Sân bay – Vũng Tàu chỉ có 2 trạm, không sinh ra đoạn nào): mô hình cây không ngoại suy được, nên dùng quãng đường dọc lộ trình chia vận tốc trung vị theo giờ cao điểm.
14. **Thời gian chạy lịch sử của đoạn** (`hist_travel_seg`, `hist_travel_seg_rush`, thêm ngày 12/12): trung bình thời gian chạy các chuyến trước trên cùng đoạn. Bổ sung cho `distance_m` ở các đoạn xe phải đi vòng xa.
15. **Mỗi chuyến (trip_id) là một xe.** Bộ mô phỏng dùng lại 10 biển số cho mỗi tuyến, nên với 30 chuyến/ngày một `vehicle_id` chạy nhiều chuyến cùng lúc (lúc 17:30 có 516/595 biển số như vậy). Inference vì thế định danh xe theo `trip_id`.
16. **Phân biệt đầu và cuối tuyến vòng.** Tuyến vòng có điểm đầu và điểm cuối gần nhau, nên chỉ chiếu vị trí xe vào điểm gần nhất là chưa đủ. Service lấy mọi điểm lộ trình gần xe làm ứng viên rồi chọn: nếu đã biết vị trí trước của chuyến thì lấy điểm đầu tiên không lùi lại; nếu chưa thì lấy điểm có hướng lộ trình khớp hướng xe (`heading`, lệch < 60°).
17. **Đã thử nhưng không dùng:** khi xe đang `CONGESTED`, lấy max(dự báo, quãng còn lại / vận tốc hiện tại). Kết quả tệ hơn (MAE trạm 1 nội thành 34s → 45s), vì đoạn kẹt của simulator thường hết trước khi tới trạm kế tiếp.
18. **Lưu mô hình không phụ thuộc phiên bản thư viện** (`src/ml/artifacts_io.py`): LightGBM lưu dạng văn bản, hồi quy tuyến tính lưu hệ số, bảng tra cứu lưu dạng list. Pickle trực tiếp đối tượng pandas lưu bằng pandas 3 sẽ không mở được bằng pandas 2 (lỗi `StringDtype.__init__()`). Đã kiểm tra: dự báo giống hệt nhau trên pandas 2.3 và 3.0.

## 5. Hạn chế: nói thẳng trong chương 4

- **Số khách là dữ liệu giả lập.** Simulator sinh khách lên bằng `randint(5,15)` nếu giờ cao điểm hoặc trạm Bến xe/Nhà chờ, ngược lại `randint(0,4)`. Phần còn lại sau khi biết 2 yếu tố này là ngẫu nhiên đều, nên R² khoảng 0,8 là gần trần. Kết luận đúng là: mô hình học lại được luật sinh dữ liệu (thể hiện qua độ quan trọng đặc trưng), và hệ thống sẵn sàng cho dữ liệu thật (thẻ vé, camera đếm khách).
- **Khách xuống phụ thuộc số khách đang trên xe** (`randint(0, min(10, load))`). Có `avg_load_before` thì R² đạt 0,34; phần còn lại là ngẫu nhiên đều của simulator.
- Ở đánh giá (a), số khách trên xe của trạm xuất phát lấy từ dữ liệu thật; khi chạy thật thì phải tự cộng dồn từ dự báo (mục 4.12), nên kết quả thật có thể kém hơn (a) một chút. Đánh giá (b) phản ánh đúng cách chạy thật.
- **Đuôi sai số lớn của ETA đầu-cuối** (5% cặp chiếm 54% tổng sai số) đến từ 2 nguồn:
  1. **Điểm kẹt xe ngẫu nhiên của simulator.** Vào giờ cao điểm, mỗi chuyến có 15 điểm lộ trình liên tiếp, chọn ngẫu nhiên ở khoảng 30–60% tuyến, chạy 2,5–6,5 km/h. Trên đoạn dài có ít điểm lộ trình, 15 điểm có thể dài nhiều km, làm chuyến đó chậm hơn lịch sử cả nghìn giây. Vị trí kẹt đổi theo từng chuyến nên lịch sử không đoán trước được.
  2. **Đoạn đầu tuyến chưa có trong dữ liệu train.** Simulator thường không ghi nhận lần dừng ở trạm đầu, nên đoạn trạm 0 → 1 không có lịch sử và phải dùng cách tính dự phòng (mục 4.13).
- Tuyến liên tỉnh rất dài bị ảnh hưởng nặng nhất (mục 3b). Hướng cải thiện: đặc trưng vận tốc thời gian thực từ `silver/route_speed_window`; dữ liệu thật có kẹt xe lặp lại theo địa điểm thay vì ngẫu nhiên.
- Ở trạm cuối tuyến, xe đang đứng sát trạm có thể cho ETA ≈ 0s. Đây là hành vi mong muốn: xe đang tới.

## 6. Việc còn chờ người khác

- **Nhật: xong (07/12).** Đã thêm `avg_load_before` (kiểm tra: tải trước + lên − xuống = tải sau, khớp 100%) và `stop_geo_order` / `is_sequential`. Số đoạn `stops_skipped < 0` giảm từ 3.402 còn 1.554 (0,3%, đúng như Nhật ghi trong `medallion_schema.md`), và code ML lọc bỏ chúng. 11/11 test của Nhật pass.
- **Minh:** `inference_service.py` ghi đúng schema `stop_predictions` hiện có (`stop_id, route_id, route_no, next_bus_eta_seconds, predicted_boarding, predicted_alighting, predicted_at`). Service xóa dự báo cũ hơn 1 giờ. API `/api/stops/{stop_id}/predictions` không cần sửa.
- **Bộ dữ liệu chính thức: xong (12/12).** Phát chia sẻ `data/lake/`; mô hình đã train lại, số liệu mục 3 là bản cuối.
- **Phát / Nhật, cần xem trước khi demo:** bộ mô phỏng dùng lại 10 biển số mỗi tuyến, nên một `vehicle_id` chạy nhiều chuyến cùng lúc. Bảng `live_bus_status` có khóa chính `vehicle_id`, vì vậy các chuyến này ghi đè lên nhau: dashboard sẽ thấy xe "nhảy" qua lại và inference chỉ thấy khoảng một nửa số xe. Cách sửa: simulator cấp biển số riêng cho các chuyến chạy cùng lúc, hoặc đổi khóa chính `live_bus_status` sang `trip_id`. Code ML đã dùng `trip_id` nên không cần sửa thêm.

## 7. Dàn ý chương 4

1. Bài toán: dự báo khách lên/xuống, dự báo ETA; đầu vào là bảng Gold.
2. EDA: phân bố khách theo giờ (đỉnh 7h, 17h), theo loại trạm; phân bố thời gian chạy đoạn.
3. Feature engineering: 3 nhóm đặc trưng; rò rỉ dữ liệu và cách tránh (mục 4.1–4.2).
4. Mô hình 1: baseline với LightGBM, bảng chỉ số, độ quan trọng đặc trưng, phân tích trần R².
5. Mô hình 2: segment model, dwell model, ETA cộng dồn, biểu đồ sai số theo số trạm; kiểm tra đầu-cuối tách nội thành / liên tỉnh.
6. Triển khai: inference service → Postgres → API/Dashboard.
7. Hạn chế và hướng phát triển: dữ liệu thật, `load_before`, dùng `route_speed_window` từ streaming làm đặc trưng thời gian thực, Spark MLlib.
