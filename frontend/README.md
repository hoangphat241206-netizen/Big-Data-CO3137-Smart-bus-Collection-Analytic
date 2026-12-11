# SMARTBUS HCMC — WEB GIS & BIG DATA ANALYTICS DASHBOARD

Giao diện Web GIS & Dashboard phân tích dữ liệu lớn của hệ thống **Smart Bus Collection & Analytics**, xây dựng bằng **React + TypeScript + Vite + Tailwind CSS + Leaflet + Recharts**, kết nối trực tiếp tới FastAPI Backend (`src/backend/`) và hỗ trợ chế độ dữ liệu chuẩn cục bộ (`data/master/` + `results/`).

## 4 Trang chức năng chính
1. **Bản đồ Trực tiếp (Live GIS Map Dashboard):**
   - Tra cứu 181 tuyến TP.HCM, tự động nạp biến thể **Lượt đi / Lượt về** từ `dim_route_vars` (kèm cự ly km, thời gian kế hoạch, số xe live, timeline trạm theo `stop_order`).
   - Vẽ polyline lộ trình (`dim_paths`), trạm dừng (`dim_stops`, tự gom cụm khi xem toàn TP.HCM), lớp phủ Heatmap mật độ trạm, và icon xe buýt trực tiếp (`/api/buses/live`, polling 2.5s có nút Tạm dừng/Tiếp tục) xoay theo `heading` và tô màu theo trạng thái (`MOVING`, `AT_STOP`, `CONGESTED`).
   - Drawer chi tiết khi bấm vào **Trạm** (địa chỉ đầy đủ, loại trạm, hỗ trợ khuyết tật, các tuyến đi qua, bảng **ETA đếm ngược** đa tuyến + dự báo khách lên/xuống từ LightGBM) hoặc **Xe** (biển số, tuyến, vận tốc, góc hướng, thanh tải `passenger_load / 80`).
2. **Phân tích Lưu lượng & Heatmap (Analytics Dashboard):**
   - Biểu đồ lưu lượng hành khách theo khung giờ `0h–23h` nổi bật 2 khung giờ cao điểm (`07:00–08:30`, `16:30–18:30`), chế độ so sánh Cao điểm vs Giờ thường.
   - Bản đồ Heatmap mật độ trạm đông khách có lọc Quận/Huyện và chuyển tiêu chí (Lượng khách / Số tuyến).
   - Biểu đồ phân bố Quận/Huyện, Top trạm trung chuyển, Top tuyến và bảng điểm nghẽn `CONGESTED`.
3. **Chi tiết AI & Đánh giá Mô hình (ML Insights):**
   - Trực quan hóa kết quả thực từ `results/ml_passenger_metrics.json`, `results/ml_eta_metrics.json` và `results/ml_inference_eval.json`: LightGBM vs Baseline, Feature Importance (Gain), sai số ETA cộng dồn 1→30 trạm tách biệt Nội thành (≤ 40 km) và Liên tỉnh (> 40 km).
4. **Trạng thái Hệ thống & Benchmark Spark (Pipeline Monitor):**
   - KPI trực tiếp toàn mạng + cấu hình nút đo (`results/system_info.json`).
   - Biểu đồ mở rộng Batch (S/M/L/XL tới 58,19 triệu dòng), tinh chỉnh cấu hình (Shuffle, Broadcast, Cache, Nén Parquet), Streaming 100→10.000 tin/s và thư viện 6 ảnh biểu đồ gốc từ `results/figures/`.

## Cách chạy

### 1. Chạy Backend FastAPI (từ thư mục gốc dự án)
```bash
uvicorn src.backend.main:app --reload --port 8000
```

### 2. Chạy Frontend (từ thư mục `frontend/`)
```bash
cd frontend
npm install
npm run dev
```
Truy cập: `http://localhost:5173` (tự động proxy `/api` và `/health` sang `http://localhost:8000`; nếu Backend chưa bật, giao diện tự động dùng bộ dữ liệu thật 181 tuyến sinh từ `data/master/` & `results/`).

### 3. Build production
```bash
cd frontend
npm run build
npm run preview
```
