# HƯỚNG DẪN XÂY DỰNG WEB GIS DASHBOARD (DÀNH CHO MINH)

Thư mục này dành cho việc phát triển giao diện Web Bản đồ số và Dashboard hiển thị dữ liệu lớn của hệ thống Smart Bus.

---

## 1. MỤC TIÊU CẦN ĐẠT ĐƯỢC (CHƯƠNG 5 BÁO CÁO)
1. **Bản đồ số TP.HCM:** Vẽ lộ trình các tuyến xe buýt (`dim_paths`) và các điểm dừng trạm (`dim_stops`).
2. **Theo dõi xe buýt trực tiếp:** Hiển thị icon các xe buýt đang di chuyển với vị trí lấy từ API `/api/buses/live` (cập nhật 1–3s một lần).
3. **Popup thông tin trạm dừng:** Khi người dùng bấm vào một trạm:
   - Hiển thị tên trạm, loại trạm (`Bến xe`, `Nhà chờ`), danh sách tuyến đi qua.
   - Hiển thị thời gian xe buýt sắp tới trạm (**ETA đếm ngược**) lấy từ API `/api/stops/{stop_id}/predictions`.
   - Hiển thị dự báo số khách lên (`predicted_boarding`) và khách xuống (`predicted_alighting`).
4. **Biểu đồ phân tích:** Biểu đồ lượng khách theo khung giờ và Heatmap mật độ trạm đông khách.

---

## 2. LỰA CHỌN CÔNG NGHỆ KHUYẾN NGHỊ (CHỌN 1 TRONG 2)

### Lựa chọn 1: Streamlit + Folium / PyDeck (Nhanh nhất cho sinh viên Data)
- **Ưu điểm:** Viết 100% bằng Python, tích hợp sẵn thư viện vẽ bản đồ và biểu đồ, hoàn thành chỉ trong 1–2 ngày.
- **Cách khởi tạo:**
  ```bash
  # Cài đặt
  pip install streamlit folium streamlit-folium plotly
  
  # Tạo file frontend/app.py và chạy:
  streamlit run frontend/app.py
  ```

### Lựa chọn 2: ReactJS / Next.js + Leaflet / Mapbox (Chuyên nghiệp cho Web Developer)
- **Ưu điểm:** Hiệu năng mượt mà, tùy biến UI cao cấp, phù hợp nếu Minh mạnh về Web Frontend.
- **Cách khởi tạo:**
  ```bash
  cd frontend
  npx create-react-app . # hoặc npm create vite@latest .
  npm install leaflet react-leaflet axios lucide-react
  npm start
  ```
  - Kết nối tới FastAPI backend tại: `http://localhost:8000`
