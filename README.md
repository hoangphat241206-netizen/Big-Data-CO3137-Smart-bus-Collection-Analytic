# SMART BUS COLLECTION & ANALYTICS
*(Hệ thống thu thập, xử lý Big Data và dự báo thời gian ghé trạm, lượng hành khách mạng lưới xe buýt TP.HCM)*

---

## 1. TỔNG QUAN DỰ ÁN & MỤC TIÊU (PROJECT OVERVIEW)

Hệ thống được thiết kế nhằm giải quyết bài toán quản lý và khai thác dữ liệu lớn từ mạng lưới giao thông công cộng TP.HCM (gồm 181 tuyến, 338 biến thể lộ trình, 14.060 trạm dừng và 130.363 điểm tọa độ). 

Hệ thống tập trung giải quyết 2 bài toán dự báo cốt lõi:
1. **Dự đoán thời gian xe buýt ghé trạm (ETA & Dwell Time):** Ước tính thời gian xe di chuyển đến trạm kế tiếp và thời gian dừng đón/trả khách tại trạm.
2. **Dự đoán lượng hành khách lên/xuống (Passenger Boarding & Alighting):** Dự báo biến động số lượng khách tại từng trạm theo khung giờ phục vụ điều tiết giao thông và tối ưu tần suất chuyến.

---

## 2. KIẾN TRÚC HỆ THỐNG & LUỒNG DỮ LIỆU (SYSTEM ARCHITECTURE)

Hệ thống áp dụng kiến trúc **Medallion Lite** kết hợp mô hình xử lý kép **Batch & Real-time Stream**:

```text
                     [API: ebms.vn]
                           │
                           ▼ (data_ingest.py)
                   [4 File Master Data]
                           │
         ┌─────────────────┴─────────────────┐
         ▼ (Chế độ Batch)                    ▼ (Chế độ Stream)
[bus_gps_simulator.py batch]        [bus_gps_simulator.py stream]
         │                                   │
         ▼                                   ▼
[MinIO: bronze/history/]             [Apache Kafka: bus-gps-raw]
         │                                   │
         │                                   ▼
         │                      [PySpark Structured Streaming]
         │                       (Broadcast Join dim_stops)
         │                                   │
         │                         ┌─────────┴─────────┐
         │                         ▼                   ▼
         │                  [MinIO: silver/]    [PostgreSQL: live_bus_status]
         │                         │                   │
         └────────────┬────────────┘                   │
                      ▼                                │
             [PySpark Batch ETL]                       │
                      │                                │
                      ▼                                │
            [MinIO: gold/features/]                    │
                      │                                │
                      ▼                                │
            [AI Models: LightGBM]                      │
                      │                                │
                      ▼                                │
          [PostgreSQL: stop_predictions] ◄─────────────┘
                      │
                      ▼
        [FastAPI + Streamlit Web GIS]
```

### Chi tiết phân tầng lưu trữ (Medallion Storage)
- **Tầng Bronze (`MinIO: bronze/`):** Lưu trữ dữ liệu thô nguyên bản gồm 4 bảng danh mục (`bronze/master/`) và tệp GPS lịch sử quy mô lớn (`bronze/history/fact_bus_gps_history.csv`).
- **Tầng Silver (`MinIO: silver/`):** Chứa dữ liệu làm sạch bởi PySpark (lọc tọa độ ngoại lai, gán trạm qua Geofencing Haversine $d \le 30\text{m}$, tính toán phân đoạn di chuyển).
- **Tầng Gold (`MinIO: gold/`):** Chứa tập đặc trưng tổng hợp (`features`) theo khung giờ, loại trạm, phục vụ trực tiếp huấn luyện mô hình Machine Learning.
- **Serving Layer (`PostgreSQL 16`):** Lưu trữ cấu trúc mạng lưới phục vụ tra cứu nhanh, trạng thái xe trực tiếp (`live_bus_status`) và kết quả dự báo (`stop_predictions`).

---

## 3. TECH STACK PHẦN VIỆC DATA INGESTION & HẠ TẦNG (PHÁT)

Phần việc của Phát được thiết kế tinh gọn, tối ưu tài nguyên tối đa để vận hành ổn định trên máy tính cá nhân (8GB – 16GB RAM):

- **Ngôn ngữ & Thư viện Ingestion:** Python 3.10+, `pandas`, `requests`, `click` (CLI đa chế độ), `python-dotenv`.
- **Message Broker:** Apache Kafka 7.5.0 chế độ **KRaft (Kafka Raft Metadata)** — loại bỏ hoàn toàn Apache Zookeeper giúp giảm tải hơn 40% RAM.
- **Thư viện Client Kafka:** `kafka-python-ng` (tương thích Python 3.11/3.12).
- **Object Storage:** MinIO (tương thích chuẩn AWS S3 API) phục vụ hồ dữ liệu Data Lakehouse Lite.
- **Relational Database:** PostgreSQL 16 (sử dụng kiểu dữ liệu `FLOAT` cho tọa độ và B-Tree Index, không dùng extension PostGIS phức tạp để tiết kiệm bộ nhớ).
- **Database Driver:** `psycopg2-binary`, `sqlalchemy` phục vụ kết nối và seed dữ liệu hàng loạt.
- **Kiểm thử tự động:** `pytest`.
- **Containerization:** Docker & Docker Compose (`confluentinc/cp-kafka`, `provectuslabs/kafka-ui`, `minio/minio`, `bitnami/spark`, `postgres:16`).

---

## 4. YÊU CẦU MÔI TRƯỜNG & CÀI ĐẶT (PREREQUISITES & SETUP)

### 4.1. Yêu cầu hệ thống
- Hệ điều hành: Windows 10/11 (hỗ trợ WSL2 / Docker Desktop) hoặc Linux / macOS.
- **Docker Desktop** (RAM cấp phát khuyến nghị: 6GB – 8GB).
- **Python:** Phiên bản 3.10, 3.11 hoặc 3.12.

### 4.2. Cài đặt môi trường Python
1. Sao chép tệp biến môi trường mẫu:
   ```bash
   cp .env.example .env
   ```
2. Cài đặt các gói phụ thuộc:
   ```bash
   pip install -r requirements.txt
   ```

---

## 5. HƯỚNG DẪN VẬN HÀNH HỆ THỐNG (STEP-BY-STEP EXECUTION GUIDE)

### Bước 1: Khởi động cụm dịch vụ hạ tầng Docker
Khởi chạy đồng thời 5 container: Kafka (KRaft), Kafka UI, MinIO, Spark Master/Worker và PostgreSQL:
```bash
docker compose up -d
```
*Kiểm tra trạng thái các container:*
```bash
docker compose ps
```

### Bước 2: Khởi tạo Storage Bucket & Nạp dữ liệu vào Database
1. **Khởi tạo Bucket MinIO và đẩy Master Data lên Bronze Layer:**
   ```bash
   python src/ingestion/bronze_ingestor.py
   ```
   *Lệnh trên sẽ tự động tạo 3 bucket: `bronze`, `silver`, `gold` và đẩy 4 file CSV master vào `bronze/master/`.*

2. **Nạp 4 bảng Master Data vào PostgreSQL:**
   ```bash
   python src/ingestion/seed_postgres.py
   ```
   *Script tự động chuẩn hóa tên trường về `snake_case` và nạp vào 4 bảng: `dim_routes`, `dim_route_vars`, `dim_stops`, `dim_paths`.*

### Bước 3: Vận hành bộ giả lập dữ liệu (GPS & Passenger Simulator)

#### Chế độ Batch (Phục vụ Spark Batch ETL & AI Model Training):
Sinh tập dữ liệu lịch sử GPS kèm dữ liệu hành khách:
```bash
# Sinh dữ liệu mẫu test nhanh (2 ngày, 15 chuyến/tuyến/ngày):
python src/ingestion/bus_gps_simulator.py batch --days 2 --trips 15

# Sinh dữ liệu quy mô lớn (~5GB):
python src/ingestion/bus_gps_simulator.py batch --days 25 --trips 40
```
*Dữ liệu được ghi trực tiếp vào `data/history/fact_bus_gps_history.csv`.*

#### Chế độ Real-time Stream (Bắn dữ liệu vào Kafka topic `bus-gps-raw`):
```bash
# Phát luồng liên tục các xe đang chạy thực tế với chu kỳ 1.0 giây
python src/ingestion/bus_gps_simulator.py stream --interval 1.0
```

### Bước 4: Danh mục Web Dashboard & Giao diện quản trị

| Dịch vụ | Địa chỉ URL | Thông tin xác thực / Ghi chú |
| :--- | :--- | :--- |
| **Kafka UI** | `http://localhost:8085` | Giám sát topic `bus-gps-raw`, consumer group |
| **MinIO Console** | `http://localhost:9001` | User: `minioadmin` / Pass: `minioadminpassword` |
| **Spark Master UI**| `http://localhost:8080` | Quản trị cụm Spark Master và Worker nodes |
| **PostgreSQL** | `localhost:5432` | DB: `smart_bus_db`, User: `busadmin`, Pass: `buspassword` |

---

## 6. KIỂM THỬ HỆ THỐNG & TÍNH TOÀN VẸN (TESTING)

Dự án tích hợp bộ kiểm thử tự động với `pytest` kiểm tra chặt chẽ các điều kiện biên và Data Contract:
- **Unit Tests:** Kiểm tra giải thuật Haversine, Bearing, logic nhận diện giờ cao điểm TP.HCM, thuật toán Geofencing trạm dừng và ràng buộc sức chứa hành khách ($0 \le \text{passenger\_load} \le 80$).
- **Integration Tests:** Kiểm tra data sanity của 4 tệp danh mục gốc (181 tuyến, 338 biến thể, 14.060 trạm dừng, 130.363 điểm tọa độ) và pipeline sinh dữ liệu 15 trường.

Thực thi kiểm thử:
```bash
pytest tests/ -v
```

---

## 7. BÀN GIAO & TÍCH HỢP CHO CÁC THÀNH VIÊN KHÁC

Hạ tầng và module Ingestion đã hoàn thành, chuẩn hóa sẵn sàng để các thành viên tiếp nhận và triển khai tiếp phần việc:

### 1. Bàn giao cho Nhật (Data Engineer 2 - PySpark Streaming & Batch ETL)
- **Hạ tầng Spark:** Cụm `bus-spark-master` (`spark://spark-master:7077`) và `bus-spark-worker` đã sẵn sàng, liên kết mạng nội bộ `bus-net`.
- **Dữ liệu Master:** Nằm tại `data/master/` (đã mount vào container tại `/opt/spark-apps/data/master`) và trên MinIO `bronze/master/`.
- **Luồng Stream (Input cho `spark_streaming.py`):**
  - Kafka Broker: `kafka:29092` (nội bộ container) hoặc `localhost:9092` (máy host).
  - Kafka Topic: `bus-gps-raw`.
- **Dữ liệu Batch (Input cho `spark_batch_etl.py`):**
  - Tệp lịch sử: `data/history/fact_bus_gps_history.csv` (mount tại `/opt/spark-apps/data/history/`).
- **Data Contract chuẩn 15 trường:**
  ```json
  {
    "timestamp": "2026-10-01 07:15:30",
    "vehicle_id": "51B-08003",
    "trip_id": "T_20261001_8_1_2",
    "route_id": 8,
    "route_no": "08",
    "route_var_id": 1,
    "latitude": 10.778519,
    "longitude": 106.707311,
    "speed_kmh": 0.0,
    "heading": 195.6,
    "status": "AT_STOP",
    "stop_id": 1420,
    "passengers_boarding": 8,
    "passengers_alighting": 3,
    "passenger_load": 32
  }
  ```

### 2. Bàn giao cho Nguyên (AI/ML Engineer - LightGBM / XGBoost)
- **Dữ liệu huấn luyện:** Tập dữ liệu lịch sử tại `data/history/fact_bus_gps_history.csv` đã có sẵn các nhãn phục vụ bài toán:
  - Dự đoán ETA: `timestamp`, `route_id`, `route_var_id`, `latitude`, `longitude`, `speed_kmh`.
  - Dự đoán Dwell Time & Hành khách: `stop_id`, `passengers_boarding`, `passengers_alighting`, `passenger_load`, `status == 'AT_STOP'`.
- Sau khi Nhật chạy `spark_batch_etl.py`, Nguyên nhận tiếp bảng đặc trưng tại `MinIO: gold/features/` để tiến hành Feature Engineering và huấn luyện mô hình trong `src/ml/train_models.py`.

### 3. Bàn giao cho Minh (Backend & Web GIS Dashboard)
- **Cơ sở dữ liệu PostgreSQL (`smart_bus_db`):** Đã khởi tạo schema chuẩn và seed đầy đủ dữ liệu thực tế tại các bảng:
  - `dim_routes`, `dim_route_vars`, `dim_stops`, `dim_paths`: Cung cấp danh mục cho FastAPI xây dựng API tra cứu tuyến, lộ trình và trạm dừng.
  - `live_bus_status`: Bảng tiếp nhận dữ liệu thời gian thực từ Spark Streaming để hiển thị vị trí xe trên bản đồ Streamlit / Leaflet.
  - `stop_predictions`: Bảng lưu kết quả dự báo ETA và lượng khách từ model của Nguyên để Dashboard hiển thị cho người dùng.
