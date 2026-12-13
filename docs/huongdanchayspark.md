# Hướng dẫn chạy phần Spark (A → Z)

Tài liệu cho teammate chạy lại phần xử lý dữ liệu Spark (Batch ETL, Gold Feature Store, Streaming, Benchmark) trên máy của mình. Các lệnh bên dưới đã được chạy thật trên WSL2 (Ubuntu) với Python 3.12, Java 21 và Docker Desktop.

**Mục lục**

0. [Phần này làm gì, ai lấy gì](#0-phần-này-làm-gì-ai-lấy-gì)
1. [Yêu cầu](#1-yêu-cầu)
2. [Cài đặt (làm một lần)](#2-cài-đặt-làm-một-lần)
3. [Kiểm tra cài đặt](#3-kiểm-tra-cài-đặt)
4. [Cách 1: chạy nhanh, không cần Docker](#4-cách-1-chạy-nhanh-không-cần-docker)
5. [Cách 2: chạy đầy đủ với Docker](#5-cách-2-chạy-đầy-đủ-với-docker-minio--kafka--postgres)
   - [5B. Cách 3: chạy Spark trên cụm Docker Compose](#5b-cách-3-chạy-spark-trên-cụm-docker-compose-sparkspark-master7077)
6. [Lấy dữ liệu cho phần việc của bạn](#6-lấy-dữ-liệu-cho-phần-việc-của-bạn)
7. [Benchmark hiệu năng (tùy chọn)](#7-benchmark-hiệu-năng-tùy-chọn)
8. [Dừng và dọn dẹp](#8-dừng-và-dọn-dẹp)
9. [Sự cố thường gặp](#9-sự-cố-thường-gặp)
10. [Tra cứu nhanh](#10-tra-cứu-nhanh)

---

## 0. Phần này làm gì, ai lấy gì

```
Simulator ─► CSV lịch sử ─► [Batch ETL] ─► Silver ─► [Feature Store] ─► Gold ─► Nguyên (huấn luyện ML)
Simulator ─► Kafka ───────► [Streaming + geofencing] ─► PostgreSQL live_bus_status ─► Minh (bản đồ)
```

| Bạn là | Bạn cần | Đọc mục |
|---|---|---|
| Nguyên (ML) | Hai bảng Gold: `gold_stop_passenger_features`, `gold_segment_travel_time` | 4, rồi 6.1 |
| Minh (dashboard/backend) | Bảng `live_bus_status` trong PostgreSQL có dữ liệu thời gian thực | 5, rồi 6.2 |
| Người muốn chạy lại toàn bộ | Tất cả | 2 → 5 |

Mô tả cột của từng bảng: `docs/medallion_schema.md`. Giải thích thiết kế và số đo: `docs/sparkdistributing.md`.

## 1. Yêu cầu

- **Hệ điều hành:** Linux, macOS, hoặc **Windows qua WSL2 (Ubuntu)**. Trên Windows hãy chạy mọi lệnh **trong WSL**, không chạy trực tiếp bằng PowerShell (Spark cần `winutils`, rất dễ lỗi).
- **Đặt project trong thư mục home của WSL** (ví dụ `~/Big-Data---Smart-bus-Collection-Analytic`), không đặt dưới `/mnt/c/...` vì chạy Spark ở đó chậm hơn nhiều.
- **RAM:** tối thiểu 8 GB (khuyến nghị 16 GB nếu muốn chạy benchmark).
- **Docker Desktop** (chỉ cần cho Cách 2): bật *Settings → Resources → WSL Integration* cho bản Ubuntu của bạn.
- **Internet** ở lần chạy đầu (tải thư viện Python và các connector Spark).

## 2. Cài đặt (làm một lần)

### 2.1. Java và công cụ cơ bản

```bash
sudo apt update
sudo apt install -y openjdk-17-jdk unzip git
java -version        # bản 17 hoặc 21 đều chạy được
```

### 2.2. Lấy mã nguồn

```bash
cd ~
git clone <URL-repo-của-nhóm> Big-Data---Smart-bus-Collection-Analytic
cd Big-Data---Smart-bus-Collection-Analytic
```

### 2.3. Python 3.12 và môi trường ảo

> **Không dùng Python hệ thống** nếu nó là bản quá mới (ví dụ 3.14): PySpark 3.5.0 chưa hỗ trợ, và Ubuntu mới còn báo `externally-managed-environment`. Dùng `uv` để có đúng Python 3.12.

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
source ~/.bashrc
uv --version

uv venv --python 3.12 .venv
source .venv/bin/activate        # đầu dòng lệnh sẽ có (.venv)

uv pip install pyspark==3.5.0 pyarrow pandas setuptools python-dotenv click pytest matplotlib \
  minio kafka-python-ng sqlalchemy psycopg2-binary "psycopg[binary]"
```

- Bước cài `pyspark` nặng khoảng 300 MB, mất **3 đến 10 phút**. Dòng xoay `⠧ pyspark==3.5.0` là đang tải, **đừng bấm Ctrl+C**; chờ đến khi hiện `Installed ... packages`.
- **Mỗi lần mở terminal mới** phải chạy lại: `cd ~/Big-Data---Smart-bus-Collection-Analytic && source .venv/bin/activate`.

## 3. Kiểm tra cài đặt

```bash
export STORAGE_MODE=local
python -m pytest -q
```

Kết quả đúng: **`14 passed`** (khoảng 10 đến 30 giây). Nếu không ra số này, xem [mục 9](#9-sự-cố-thường-gặp) trước khi làm tiếp.

---

## 4. Cách 1: chạy nhanh, không cần Docker

Chạy toàn bộ Batch (Bronze → Silver → Gold) ngay trên đĩa máy bạn, ghi vào thư mục `data/lake/`. Dùng cách này nếu bạn chỉ cần dữ liệu Gold (Nguyên) hoặc muốn thử nhanh.

> Mọi lệnh trong mục này cần `export STORAGE_MODE=local` ở **mỗi terminal mới**.

```bash
export STORAGE_MODE=local

# 1) Sinh dữ liệu GPS giả lập: 1 ngày, 1 chuyến/tuyến, toàn bộ 338 biến thể (~25 MB, ~244 nghìn dòng, ~10 giây)
python -m src.benchmark.gen_data --name quick --days 1 --trips 1

# 2) Bronze -> Silver
python -m src.processing.batch.spark_batch_etl --input data/history/bench_quick.csv

# 3) Silver -> Gold
python -m src.processing.batch.create_feature_store

# 4) Kiểm tra
find data/lake -maxdepth 3 -type d
```

**Kết quả đúng:**

- Bước 2 in `[✓] Silver có N bản ghi sạch` (N cỡ vài trăm nghìn).
- Bước 3 in ba dòng `[✓]`: `stop_visits`, `Gold passenger features`, `Gold segment travel time`.
- Bước 4 thấy đủ 4 thư mục:
  - `data/lake/silver/fact_bus_gps`
  - `data/lake/silver/stop_visits`
  - `data/lake/gold/features/gold_stop_passenger_features`
  - `data/lake/gold/features/gold_segment_travel_time`

Muốn dữ liệu to hơn (để huấn luyện thử): tăng `--trips` (mỗi đơn vị khoảng 25 MB). Ví dụ `--name S --days 1 --trips 4` cho khoảng 120 MB, rồi thay `--input data/history/bench_S.csv` ở bước 2.

Các dòng `WARN` (hostname, native-hadoop, truncated plan) là bình thường, bỏ qua.

---

## 5. Cách 2: chạy đầy đủ với Docker (MinIO + Kafka + PostgreSQL)

Cách này dựng hạ tầng thật: dữ liệu nằm trong MinIO, luồng chạy qua Kafka, vị trí xe ghi vào PostgreSQL.

### 5.1. Bật hạ tầng

```bash
cp .env.example .env            # chỉ cần làm một lần
docker compose up -d kafka kafka-ui minio postgres
docker compose ps               # cả 4 container phải ở trạng thái running/Up
```

> **Chỉ bật 4 dịch vụ trên.** Đừng chạy `docker compose up` không tham số: image `bitnami/spark` trong file compose có thể không còn tải được, và Spark đã chạy sẵn trong môi trường Python của bạn (chế độ `local[*]`) nên không cần container Spark.
>
> Lần đầu Docker tải image nên mất vài phút. MinIO dùng image bản sao `scnd/minio-mirror` vì image gốc đã bị gỡ khỏi Docker Hub (đã sửa sẵn trong `docker-compose.yml`).

### 5.2. Nạp dữ liệu danh mục và lịch sử

Đợi khoảng 20 giây sau khi container lên, rồi:

```bash
# Sinh file lịch sử (ví dụ 1 ngày, 4 chuyến/tuyến, ~120 MB)
python -m src.ingestion.bus_gps_simulator batch --days 1 --trips 4 \
  --output-file data/history/fact_bus_gps_history.csv

# Đẩy danh mục (bronze/master) lên MinIO
python -m src.ingestion.bronze_ingestor

# Đẩy file lịch sử (bronze/history) lên MinIO
python -c "
from src.ingestion.bronze_ingestor import *
c = get_minio_client(); ensure_buckets_exist(c); upload_history_data(c)"

# Nạp các bảng dim_* vào PostgreSQL
python -m src.ingestion.seed_postgres
```

**Kiểm tra:**

- Mở `http://localhost:9001` (đăng nhập `minioadmin` / `minioadminpassword`): bucket `bronze` phải có `master/` và `history/`.
- Đếm số trạm trong Postgres, phải ra **14060**:

```bash
docker exec bus-postgres psql -U busadmin -d smart_bus_db -c "SELECT count(*) FROM dim_stops;"
```

### 5.3. Batch trên MinIO

```bash
unset STORAGE_MODE              # BẮT BUỘC: bỏ chế độ local để Spark ghi vào MinIO
echo "STORAGE_MODE=[$STORAGE_MODE]"   # phải in ra STORAGE_MODE=[]

python -m src.processing.batch.spark_batch_etl
python -m src.processing.batch.create_feature_store
```

Lần đầu Spark tải connector `hadoop-aws` nên có thể đứng vài phút ở đầu, đừng bấm Ctrl+C. Kết quả đúng: các dòng `[✓]` với đường dẫn dạng `s3a://silver/...` và `s3a://gold/...`; bucket `silver` và `gold` trên MinIO có dữ liệu.

### 5.4. Streaming (cần 2 terminal)

Tạo topic Kafka (an toàn nếu đã tồn tại):

```bash
docker exec bus-kafka kafka-topics --create --if-not-exists \
  --topic bus-gps-raw --bootstrap-server kafka:29092 --partitions 3 --replication-factor 1
```

**Terminal 1: Spark Streaming** (để chạy liên tục):

```bash
cd ~/Big-Data---Smart-bus-Collection-Analytic && source .venv/bin/activate
unset STORAGE_MODE
python -u -m src.processing.streaming.spark_streaming_geofencing \
  --no-window --checkpoint-dir data/checkpoints/run_$(date +%H%M%S) \
  2>&1 | grep --line-buffered -aE "^\[batch|ERROR MicroBatch|STREAM_FAILED"
```

- Màn hình **im lặng 1 đến 3 phút** lúc đầu là bình thường (Spark khởi động, lần đầu còn tải connector Kafka, và bộ lọc `grep` giấu mọi log khác).
- `--no-window` tắt truy vấn cửa sổ trượt (xem lưu ý bên dưới). `--checkpoint-dir` dùng thư mục mới mỗi lần chạy để không bị lỗi trạng thái cũ.

Đợi khoảng 60 đến 90 giây rồi mở **Terminal 2: phát dữ liệu GPS** (`cd` và `source .venv/bin/activate` lại):

```bash
python -m src.ingestion.bus_gps_simulator stream
```

Nếu lệnh này báo thiếu tham số, xem `python -m src.ingestion.bus_gps_simulator --help`.

**Dấu hiệu chạy đúng:** Terminal 1 bắt đầu in các dòng `[batch N] ... ping trong ...s` (mỗi 5 giây có một batch).

> **Về cửa sổ trượt (Truy vấn B).** Nếu bỏ `--no-window`, job sẽ chạy thêm truy vấn tính tốc độ trung bình theo cửa sổ 5 phút trượt 1 phút và ghi vào `silver/route_speed_window`. Trong một lần chạy với Docker, truy vấn này từng chết với lỗi `...state/0/7/1.delta does not exist` (nguyên nhân chưa xác định được). Muốn thử, dùng checkpoint mới như trên và xóa dữ liệu streaming cũ (xem [mục 8](#8-dừng-và-dọn-dẹp)); nếu gặp lại lỗi này thì quay về `--no-window`.

### 5.5. Kiểm tra streaming

Sau 1 đến 2 phút, ở một terminal thứ ba:

```bash
docker exec bus-postgres psql -U busadmin -d smart_bus_db \
  -c "SELECT count(*) AS so_xe, max(timestamp) AS moi_nhat FROM live_bus_status;"
```

`so_xe` lớn hơn 0 và `moi_nhat` gần giờ hiện tại, chạy lại lệnh sau vài giây thì `moi_nhat` tăng. Xem thêm:

- Kafka UI: `http://localhost:8085` (topic `bus-gps-raw` có tin nhắn tăng dần).
- MinIO: bucket `silver` có thư mục `live_gps/`.

---

## 5B. Cách 3: chạy Spark trên cụm Docker Compose (`spark://spark-master:7077`)

### 5B.1. Chuẩn bị thư viện cho container Spark (làm một lần)

Image `bitnamilegacy/spark:3.5.0` chỉ có PySpark chuẩn, thiếu `python-dotenv` mà `src/processing/config.py` đang import. Cài vào thư mục dùng chung `.spark_deps` (đã mount sẵn vào container):

```bash
pip install --target ./.spark_deps python-dotenv
```

### 5B.2. Bật toàn bộ cụm Docker (bao gồm Spark Master & Worker)

```bash
docker compose up -d
docker compose ps               # kiểm tra bus-spark-master và bus-spark-worker đang Up
```

> **Lưu ý:** Trước khi chạy Batch/Streaming trên cụm Docker, dữ liệu danh mục và lịch sử phải được nạp lên MinIO và PostgreSQL như ở [mục 5.2](#52-nạp-dữ-liệu-danh-mục-và-lịch-sử).

### 5B.3. Chạy Batch trên cụm Spark Docker

Các service `spark-batch-etl` và `spark-feature-store` được gắn `profiles: ["batch"]` để chỉ chạy khi bạn gọi:

```bash
# 1) Bronze -> Silver
docker compose run --rm spark-batch-etl

# 2) Silver -> Gold Feature Store
docker compose run --rm spark-feature-store
```

### 5B.4. Chạy Streaming nền trên cụm Spark Docker

Service `spark-streaming` dùng `profiles: ["streaming"]` và tự chờ Kafka, MinIO, PostgreSQL ở trạng thái `healthy`:

```bash
# Bật Spark Streaming chạy nền
docker compose --profile streaming up -d

# Xem log để theo dõi từng micro-batch
docker logs -f bus-spark-streaming
```

Ở một terminal khác, chạy bộ phát dữ liệu GPS vào Kafka:

```bash
python -m src.ingestion.bus_gps_simulator stream
```

Khi không cần chạy Streaming nữa, dừng riêng container này bằng:

```bash
docker compose --profile streaming stop spark-streaming
```

**Kiểm tra:**

- Mở **Spark Master UI** tại `http://localhost:8080`: thấy Worker (`4 cores`, `4G RAM`) và các ứng dụng trong mục **Running Applications** / **Completed Applications**.
- **Lưu ý hiệu năng:** Worker trong Docker hiện giới hạn `4 cores` và truyền dữ liệu qua MinIO (`s3a`), nên chạy Batch trên tập lớn (~10 GB) sẽ chậm hơn `local[*]` ở Cách 2. Nên dùng Cách 2 khi cần xử lý Batch nhanh và dùng Cách 3 khi cần demo cụm Spark hoặc chạy Streaming nền.

---

## 6. Lấy dữ liệu cho phần việc của bạn

### 6.1. Nguyên: đọc hai bảng Gold

| Bảng | Dùng cho | Nhãn (target) |
|---|---|---|
| `gold_segment_travel_time` | Mô hình ETA | `travel_seconds` |
| `gold_stop_passenger_features` | Mô hình khách lên/xuống | `sum_boarding`, `sum_alighting` |

**Cách đơn giản nhất (sau Cách 1):** đọc thẳng bằng pandas.

```python
import pandas as pd
eta = pd.read_parquet("data/lake/gold/features/gold_segment_travel_time")
pax = pd.read_parquet("data/lake/gold/features/gold_stop_passenger_features")
print(eta.shape, pax.shape)
```

Chúng là **thư mục** Parquet, không có đuôi `.parquet` ở tên.

**Nếu dữ liệu nằm trong MinIO (sau Cách 2):**

```python
from src.processing import config
spark = config.get_spark_session("read-gold")      # cần unset STORAGE_MODE
df = spark.read.parquet(config.layer_path("gold", "features/gold_segment_travel_time"))
eta = df.toPandas()
```

> **Cảnh báo dữ liệu giả lập:** toàn bộ dữ liệu do simulator sinh ra, nên mô hình sẽ học lại chính các quy luật đã lập trình (giờ cao điểm chậm hơn, kẹt xe...). Độ chính xác mô hình không phản ánh dữ liệu thực, hãy ghi rõ trong báo cáo.
>
> Số khách phải lấy từ các bảng Gold, **không cộng trực tiếp** cột `passengers_boarding` trong `fact_bus_gps`: mỗi lần dừng có khoảng 4 bản tin lặp cùng giá trị nên cộng thô sẽ phóng đại khoảng 5 lần.

### 6.2. Minh: đọc vị trí xe thời gian thực

Cần chạy mục 5.1, 5.2 (phần `seed_postgres`) và 5.4 để bảng có dữ liệu. Thông tin kết nối (mặc định trong `.env.example`):

| Tham số | Giá trị |
|---|---|
| Host / Port | `localhost` / `5432` |
| Database | `smart_bus_db` |
| User / Password | `busadmin` / `buspassword` |

```sql
-- Vị trí mới nhất của từng xe (mỗi xe một dòng, được cập nhật mỗi ~5 giây)
SELECT vehicle_id, route_no, latitude, longitude, speed_kmh, status, passenger_load, timestamp
FROM live_bus_status
ORDER BY timestamp DESC
LIMIT 20;
```

Bảng danh mục để vẽ tuyến và trạm: `dim_routes`, `dim_route_vars`, `dim_stops` (14.168 dòng), `dim_paths`.

---

## 7. Benchmark hiệu năng (tùy chọn)

Chạy sau khi các mục trên đã ổn. **Đừng chạy việc nặng khác trong lúc đo**, cắm sạc và tắt chế độ ngủ của Windows. Dung lượng đĩa cần khoảng 2 GB cho ba tập dữ liệu, và RAM khuyến nghị 16 GB.

```bash
export STORAGE_MODE=local
export SPARK_DRIVER_MEMORY=6g          # nếu máy có 16 GB RAM; máy 8 GB dùng 4g

# Sinh ba tập dữ liệu (mỗi --trips khoảng 25 MB)
python -m src.benchmark.gen_data --name S --days 1 --trips 4      # ~120 MB
python -m src.benchmark.gen_data --name M --days 1 --trips 20     # ~580 MB
python -m src.benchmark.gen_data --name L --days 1 --trips 40     # ~1,2 GB

# Đo batch (chạy nền, khoảng 1 giờ; thứ tự chạy được xáo trộn để giảm nhiễu)
nohup python -m src.benchmark.run_batch_benchmark \
  --dataset S=data/history/bench_S.csv --dataset M=data/history/bench_M.csv \
  --dataset L=data/history/bench_L.csv --tune-dataset M --repeats 4 \
  > results/bench_run.log 2>&1 &
tail -f results/bench_run.log          # Ctrl+C chỉ thoát tail, benchmark vẫn chạy nền

# Tạo bảng số và biểu đồ
python -m src.benchmark.make_report
cat results/benchmark_report.md
```

Đo streaming (cần Docker như mục 5.4): bật Terminal 1 với biến `STREAM_METRICS_FILE=results/stream_metrics.jsonl` phía trước lệnh Python, rồi ở terminal khác phát tải:

```bash
python -m src.benchmark.kafka_load_generator --rates 100,500,1000,2000,5000,10000 \
  --duration 60 --cooldown 30 --source-csv data/history/bench_S.csv
```

Mức 100 tin/giây là pha khởi động. Xong thì đợi 1 phút, Ctrl+C ở Terminal 1 và chạy lại `make_report`. Chi tiết cách diễn giải số đo: mục 3.6 của `docs/sparkdistributing.md`.

---

## 8. Dừng và dọn dẹp

**Dừng các tiến trình Spark và máy phát tải:**

```bash
pkill -f spark_streaming_geofencing
pkill -f kafka_load_generator
pgrep -fa "spark_streaming_geofencing|kafka_load_generator" || echo "sạch"
```

**Làm sạch trạng thái streaming trước khi chạy lại** (xóa dữ liệu streaming cũ trong MinIO; không đụng `fact_bus_gps` và `stop_visits` của batch):

```bash
python - <<'EOF'
from src.ingestion.bronze_ingestor import get_minio_client
c = get_minio_client()
n = 0
for p in ("live_gps/", "route_speed_window/"):
    for o in c.list_objects("silver", prefix=p, recursive=True):
        c.remove_object("silver", o.object_name); n += 1
print("đã xóa", n, "object streaming cũ")
EOF
rm -rf data/checkpoints
```

**Tắt Docker:**

```bash
docker compose down          # giữ lại dữ liệu MinIO và Postgres
docker compose down -v       # xóa luôn toàn bộ dữ liệu (volume), phải nạp lại từ mục 5.2
```

**Xóa dữ liệu chạy local** để giải phóng đĩa: `rm -rf data/lake data/bench_tmp data/history/bench_*.csv`.

---

## 9. Sự cố thường gặp

| Triệu chứng | Nguyên nhân và cách xử lý |
|---|---|
| `error: externally-managed-environment` khi `pip install` | Đang dùng Python hệ thống. Làm theo mục 2.3 (tạo venv bằng `uv`) |
| `pytest` hoặc Spark lỗi lạ, Python hiển thị 3.13/3.14 | PySpark 3.5.0 chưa hỗ trợ. Dùng `uv venv --python 3.12 .venv` |
| `pyspark` tải hơn 10 phút | Mạng chậm. Đợi, hoặc dùng `pip download pyspark==3.5.0` để xem tốc độ; kiểm tra DNS của WSL |
| `JAVA_HOME is not set` / `java: command not found` | Cài Java: `sudo apt install openjdk-17-jdk` |
| `ModuleNotFoundError: src` | Chạy từ **thư mục gốc project** và dùng `python -m ...`, không dùng `python file.py` |
| `Connection refused` tới `localhost:9000` hoặc `9092` | Docker chưa chạy. `docker compose ps`, rồi `docker compose up -d kafka kafka-ui minio postgres` |
| `Cannot connect to the Docker daemon` | Mở Docker Desktop và bật WSL Integration cho Ubuntu |
| `pull access denied for minio/minio` | Dùng bản `docker-compose.yml` mới nhất của repo (đã đổi sang image bản sao). `git pull` |
| `ModuleNotFoundError: sqlalchemy` | `uv pip install sqlalchemy` |
| `no pq wrapper available` (psycopg) | `uv pip install "psycopg[binary]"` |
| `No module named 'distutils'` khi gọi `toPandas()` | Python 3.12 đã bỏ `distutils` mà PySpark 3.5.0 vẫn cần. `uv pip install setuptools` |
| Dữ liệu batch không thấy trong MinIO, mà lại ghi vào `data/lake` | Quên `unset STORAGE_MODE`. Kiểm tra bằng `echo $STORAGE_MODE`; phải rỗng khi chạy Cách 2 |
| Batch ETL báo không đọc được `s3a://bronze/history/...` | Chưa đẩy file lịch sử lên MinIO (làm lại bước `upload_history_data` ở mục 5.2) |
| Terminal streaming đứng im không in gì | Bình thường lúc đầu (khởi động, bộ lọc `grep` giấu log). Nếu quá 5 phút, chạy lại **không có** phần `\| grep ...` để xem log thật |
| Streaming chết với `...state/0/7/1.delta does not exist` | Lỗi trạng thái checkpoint của truy vấn cửa sổ trượt. Dừng hết (mục 8), xóa dữ liệu streaming cũ, chạy lại với `--no-window` và `--checkpoint-dir` mới |
| Streaming không nhận dữ liệu cũ hoặc xử lý lại dữ liệu cũ | Checkpoint cũ còn sót. Dùng `--checkpoint-dir data/checkpoints/run_<giờ>` mới mỗi lần chạy |
| `docker exec bus-kafka ... Connection refused` ngay sau khi bật | Kafka chưa sẵn sàng. Đợi 20 đến 30 giây rồi thử lại |
| `Port is already allocated` (5432, 9000, 9092...) | Có chương trình khác đang dùng cổng đó. Tắt nó hoặc đổi cổng trong `docker-compose.yml` |
| Các dòng `WARN` về hostname, `native-hadoop`, `truncated plan` | Bình thường, bỏ qua |
| `pytest` không ra `14 passed` | Quên `export STORAGE_MODE=local`, hoặc thiếu thư viện ở mục 2.3 |

Nếu vẫn lỗi: dán **dòng lỗi đầu tiên** (không phải cả log dài) cùng lệnh bạn vừa chạy vào nhóm. Với Spark, dòng đầu tiên chứa chữ `ERROR` hoặc `Exception` thường là dòng quan trọng nhất.

---

## 10. Tra cứu nhanh

### Biến môi trường

| Biến | Ý nghĩa | Mặc định |
|---|---|---|
| `STORAGE_MODE` | `local` ghi vào `data/lake/`; để trống = MinIO (`s3a`) | `s3a` |
| `SPARK_DRIVER_MEMORY` | Bộ nhớ driver Spark (ví dụ `6g`) | 1g |
| `SPARK_SHUFFLE_PARTITIONS` | Ghi đè số phân vùng shuffle | 64 (batch), 8 (streaming) |
| `SPARK_BROADCAST_THRESHOLD_MB` | Ngưỡng tự broadcast (`-1` = tắt) | 20 |
| `PARQUET_COMPRESSION` | `snappy`, `gzip` hoặc `none` | `snappy` |
| `STREAM_METRICS_FILE` | Nếu đặt, streaming ghi số đo từng micro-batch vào file này | (không đặt) |

### Đường dẫn dữ liệu

| Tầng | Local (`STORAGE_MODE=local`) | MinIO |
|---|---|---|
| Lịch sử thô | `data/history/*.csv` | `s3a://bronze/history/` |
| Silver | `data/lake/silver/{fact_bus_gps,stop_visits,live_gps,route_speed_window}` | `s3a://silver/...` |
| Gold | `data/lake/gold/features/{gold_stop_passenger_features,gold_segment_travel_time}` | `s3a://gold/features/...` |

### Cổng và tài khoản mặc định (môi trường học tập, đừng dùng cho hệ thống thật)

| Dịch vụ | Địa chỉ | Tài khoản |
|---|---|---|
| MinIO console | http://localhost:9001 | `minioadmin` / `minioadminpassword` |
| MinIO API | localhost:9000 | (cùng tài khoản trên) |
| Kafka (từ máy bạn) | localhost:9092 | không |
| Kafka UI | http://localhost:8085 | không |
| PostgreSQL | localhost:5432, db `smart_bus_db` | `busadmin` / `buspassword` |
| Spark UI (khi job đang chạy) | http://localhost:4040 | không |

### Các file chính

| File | Vai trò |
|---|---|
| `src/processing/config.py` | Cấu hình Spark, đường dẫn, kết nối MinIO/Postgres/Kafka |
| `src/processing/batch/spark_batch_etl.py` | Bronze → Silver |
| `src/processing/batch/create_feature_store.py` | Silver → Gold |
| `src/processing/streaming/spark_streaming_geofencing.py` | Kafka → geofencing → Postgres + Silver |
| `src/benchmark/` | Sinh dữ liệu, đo hiệu năng, tạo báo cáo |
| `tests/unit/test_spark_processing.py` | Kiểm thử hàm Spark |
