# Chương 3. Xử lý dữ liệu phân tán với Apache Spark

> **Trạng thái: bản nháp.** Nội dung kỹ thuật được viết từ mã nguồn trong `src/processing/`; mọi số đo lấy từ thư mục `results/` (do `src/benchmark/` tạo ra). Chỉ còn ba ảnh minh họa cần chụp và phần định dạng theo mẫu của giảng viên; danh sách ở cuối file.

---

## 3.1. Tổng quan

Chương này trình bày phần xử lý dữ liệu phân tán của hệ thống thu thập và phân tích dữ liệu xe buýt TP.HCM. Dữ liệu đầu vào là các bản tin GPS (một bản tin mỗi xe, mỗi 5 giây) cùng bốn bảng danh mục tuyến, biến thể tuyến, trạm dừng và lộ trình. Hệ thống phải thực hiện hai nhóm công việc:

- **Xử lý lô (batch):** làm sạch tập lịch sử hàng triệu bản ghi và tổng hợp thành các bảng đặc trưng (Feature Store) phục vụ huấn luyện hai mô hình học máy: dự đoán thời gian đến trạm (ETA) và dự đoán số khách lên/xuống.
- **Xử lý luồng (streaming):** đọc liên tục bản tin GPS từ Kafka, khử trùng lặp, xác định xe đang ở trạm nào bằng geofencing, cập nhật vị trí mới nhất của từng xe vào PostgreSQL phục vụ bản đồ thời gian thực, và tính tốc độ trung bình theo cửa sổ trượt trên từng đoạn tuyến.

Hai nhóm công việc dùng chung một kiến trúc dữ liệu phân tầng Medallion (Bronze, Silver, Gold) [8] và chung một bộ hàm xử lý không gian (Haversine, join với bảng trạm).

## 3.2. Kiến trúc dữ liệu Medallion

### 3.2.1. Sơ đồ luồng dữ liệu

```
 NGUỒN                          BRONZE               SILVER (Parquet)                 GOLD (Parquet)
 ────────────────────────       ──────────────       ───────────────────────          ─────────────────────────────
 API ebms.vn ─► dim_*.csv ────► bronze/master/ ──┐
                                                 │ (broadcast join)
 Simulator ─► CSV lịch sử ────► bronze/history/ ─┼─► batch ETL ─► silver/fact_bus_gps
                                                 │                      │
                                                 │                      ├─► silver/stop_visits ─┬─► gold_stop_passenger_features
                                                 │                      │                       └─► gold_segment_travel_time
 Simulator ─► Kafka bus-gps-raw ─► Spark Streaming ─┬─► silver/live_gps ─► silver/route_speed_window
                                                    └─► PostgreSQL: live_bus_status (UPSERT)
```

### 3.2.2. Các tầng dữ liệu

| Tầng | Đường dẫn (MinIO) | Nội dung | Định dạng |
|---|---|---|---|
| Bronze | `bronze/master/dim_{routes,route_vars,stops,paths}.csv` | Danh mục thô cào từ API | CSV |
| Bronze | `bronze/history/fact_bus_gps_history.csv` | Lịch sử GPS giả lập, chưa làm sạch | CSV, 15 cột |
| Silver | `silver/fact_bus_gps/` | GPS đã làm sạch, thêm `date`, `hour`, `day_of_week` | Parquet Snappy, phân vùng `date`, `route_id` |
| Silver | `silver/stop_visits/` | Mỗi dòng là một lần xe dừng tại một trạm | Parquet, phân vùng `date` |
| Silver | `silver/live_gps/` | GPS từ luồng, đã gắn trạm gần nhất và đoạn tuyến | Parquet (ghi nối tiếp) |
| Silver | `silver/route_speed_window/` | Tốc độ trung bình cửa sổ trượt theo đoạn tuyến | Parquet (ghi nối tiếp) |
| Gold | `gold/features/gold_stop_passenger_features/` | Đặc trưng khách lên/xuống theo trạm và giờ | Parquet |
| Gold | `gold/features/gold_segment_travel_time/` | Thời gian di chuyển giữa hai trạm liên tiếp | Parquet |

Chi tiết từng cột xem `docs/medallion_schema.md`.

### 3.2.3. Lý do thiết kế

- **Parquet dạng cột và nén Snappy** giúp truy vấn chỉ đọc các cột cần thiết và giảm dung lượng (mục 3.6.3).
- **Phân vùng theo `date`, `route_id`** cho phép các phép lọc theo ngày hoặc theo tuyến chỉ đọc đúng thư mục liên quan. Trước khi ghi, dữ liệu được `repartition("date", "route_id")` để mỗi phân vùng chỉ sinh ít tệp lớn thay vì nhiều tệp nhỏ.
- **Tách Silver và Gold:** Silver giữ dữ liệu sạch ở mức chi tiết từng bản tin, dùng chung cho nhiều mục đích; Gold là các bảng đã tổng hợp đúng dạng mà mô hình học máy cần, nên việc huấn luyện không phải xử lý lại dữ liệu thô.

## 3.3. Môi trường và cấu hình

### 3.3.1. Thành phần hệ thống

| Thành phần | Phiên bản / cách chạy |
|---|---|
| Apache Spark (PySpark) | 3.5.0, chế độ `local[*]` chạy trong môi trường Python ảo |
| Kafka | Confluent `cp-kafka` 7.5.0 (KRaft), chạy bằng Docker Compose |
| MinIO | Lưu trữ đối tượng tương thích S3, truy cập qua S3A (`hadoop-aws` 3.3.4) |
| PostgreSQL | 16, bảng `dim_*` và `live_bus_status` |
| Java / Python | OpenJDK 21 / Python 3.12 |
| Máy đo | 16 luồng CPU, 15,3 GB RAM, WSL2 (Ubuntu), bộ nhớ driver Spark 6 GB |

Spark được chạy ở chế độ `local[*]` thay vì cụm nhiều nút. Hạ tầng Docker chỉ gồm Kafka, MinIO và PostgreSQL. Hệ quả cho phần đánh giá hiệu năng: mọi thành phần dùng chung tài nguyên của một máy và không có chi phí truyền dữ liệu giữa các nút (mục 3.7).

### 3.3.2. Cấu hình Spark chính

| Tham số | Giá trị | Mục đích |
|---|---|---|
| `spark.sql.shuffle.partitions` | 64 (batch), 8 (streaming) | Số phân vùng sau shuffle |
| `spark.sql.adaptive.enabled` | `true` | Adaptive Query Execution, tự gộp phân vùng nhỏ |
| `spark.sql.autoBroadcastJoinThreshold` | 20 MB | Bảng nhỏ hơn ngưỡng này tự được broadcast |
| `spark.sql.sources.partitionOverwriteMode` | `dynamic` | Chỉ ghi đè đúng phân vùng được sinh ra |
| `spark.sql.parquet.compression.codec` | `snappy` | Nén Parquet |
| `spark.sql.session.timeZone` | `Asia/Ho_Chi_Minh` | Thống nhất múi giờ khi phân tích chuỗi thời gian |

Các tham số trên đọc được từ biến môi trường (`SPARK_SHUFFLE_PARTITIONS`, `SPARK_BROADCAST_THRESHOLD_MB`, `PARQUET_COMPRESSION`, `SPARK_DRIVER_MEMORY`) nên bộ benchmark thay đổi cấu hình mà không phải sửa mã.

## 3.4. Xử lý lô (Batch)

### 3.4.1. Batch ETL: Bronze sang Silver

Công việc `spark_batch_etl` đọc tệp CSV lịch sử bằng **schema khai báo tường minh** (15 trường) với chế độ `DROPMALFORMED` để loại các dòng sai cấu trúc, sau đó áp dụng hàm `clean_gps`:

| Quy tắc | Điều kiện giữ lại |
|---|---|
| Thời gian | Phân tích được theo định dạng `yyyy-MM-dd HH:mm:ss` |
| Khóa | `vehicle_id`, `trip_id`, `route_id`, `route_var_id` khác rỗng |
| Vị trí | vĩ độ trong [8,5; 12,0], kinh độ trong [106,0; 108,0] |
| Tốc độ | trong [0; 100] km/h |
| Số khách | `passenger_load` trong [0; 80]; lên/xuống không âm |
| Trạng thái | một trong `MOVING`, `CONGESTED`, `AT_STOP` |

Sau đó bản ghi trùng được loại theo khóa **(`vehicle_id`, `trip_id`, `timestamp`)** và thêm các cột `date`, `hour`, `day_of_week`.

**Vì sao không khử trùng theo (`timestamp`, `vehicle_id`)?** Mô phỏng chỉ có 10 biển số cho mỗi tuyến, nên cùng một xe có thể xuất hiện ở hai chuyến chồng giờ. Khóa hai thành phần sẽ loại nhầm bản ghi hợp lệ; thêm `trip_id` vào khóa tránh được điều này. Trên bộ thử, các dòng chèn cố ý (tọa độ ngoài vùng, tốc độ và số khách vô lý, thời gian sai định dạng, bản ghi trùng) đều bị loại, và tổng số dòng sạch khớp số dòng hợp lệ ban đầu.

### 3.4.2. Gom ping thành lần dừng trạm (`stop_visits`)

Mô phỏng ghi lại `passengers_boarding` và `passengers_alighting` trên **mọi** bản tin `AT_STOP` của cùng một lần dừng (trung bình khoảng 4 bản tin mỗi lần). Nếu cộng trực tiếp, số khách bị phóng đại: trên bộ thử, cộng thô cho **67.871** khách trong khi số đúng là **13.021** (gấp 5,2 lần). Vì vậy bước đầu tiên của Feature Store là gom các bản tin `AT_STOP` theo (`trip_id`, `vehicle_id`, `route_id`, `route_var_id`, `stop_id`):

- `arrival_ts` là thời điểm sớm nhất, `departure_ts` là thời điểm muộn nhất cộng thêm 5 giây (chu kỳ bản tin).
- `dwell_seconds = departure_ts − arrival_ts`.
- Số khách lên/xuống và tải sau khi dừng lấy **một lần** từ giá trị đầu tiên.

Bài kiểm thử đơn vị `test_stop_visits_do_not_multiply_passengers` bảo vệ hành vi này.

### 3.4.3. Gold: đặc trưng cho học máy

**a) `gold_stop_passenger_features`** (dự đoán khách lên/xuống). Khóa: (`stop_id`, `route_id`, `route_var_id`, `date`, `hour`). Gồm tổng và trung bình khách lên/xuống, tải trung bình, thời gian dừng trung bình, số lần dừng, cùng thuộc tính trạm (`stop_order`, `stop_type`, `zone`, `route_count`), thuộc tính tuyến lấy từ `dim_routes` và `dim_route_vars` (`route_no`, `route_name`, `is_outbound`, `route_var_distance_m`, `route_var_running_time_min`, `start_stop_name`, `end_stop_name`) cùng `rush_share` và `is_rush_hour` (xem lưu ý bên dưới). Tổng khách lên trong bảng Gold khớp 13.021 trên bộ thử.

**b) `gold_segment_travel_time`** (dự đoán ETA). Mỗi dòng là một lần xe đi từ trạm A đến trạm B kế tiếp trong cùng chuyến:

1. Sắp các lần dừng của chuyến theo `arrival_ts` rồi dùng hàm cửa sổ `lead()` để lấy trạm kế tiếp và giờ đến của nó.
2. **Nhãn:** `travel_seconds = giờ đến B − giờ rời A`.
3. **Tốc độ giữa hai trạm:** gán mỗi bản tin đang chạy vào trạm gần nhất đã đi qua bằng `last(..., ignorenulls=True)` trên cửa sổ theo chuyến, rồi tính tốc độ trung bình, nhỏ nhất và tỉ lệ `CONGESTED`.
4. **Khoảng cách:** Haversine giữa tọa độ hai trạm (biểu thức Spark SQL thuần, không dùng UDF).
5. **Đặc trưng thời gian:** `hour`, `day_of_week`, `is_rush_hour` (7:00–8:30 và 16:30–18:30).
6. Đặc trưng `stops_skipped = thứ tự trạm B − thứ tự trạm A − 1` ghi nhận trường hợp bản tin mô phỏng bỏ sót trạm ở giữa.
7. **Thuộc tính tuyến** (cùng bảy cột như bảng (a)), trong đó `route_var_running_time_min` là thời gian chạy theo kế hoạch của biến thể tuyến, có thể dùng làm đặc trưng cơ sở cho mô hình ETA.

> Giờ cao điểm dùng đúng định nghĩa của bộ mô phỏng (7:00–8:30 và 16:30–18:30). Bảng (a) có độ phân giải theo giờ nguyên nên một giờ có thể chỉ cao điểm một phần (ví dụ giờ 8:00–8:59 chỉ có nửa đầu): bảng ghi `rush_share` (tỉ lệ lần dừng trong giờ đó nằm trong khung cao điểm) và đặt `is_rush_hour = 1` khi `rush_share ≥ 0,5`. Bảng (b) xét theo thời điểm rời trạm. Trên bộ thử, giờ 7 có `rush_share = 1,00`, giờ 8 có 0,67 và giờ 9 có 0,00.

### 3.4.4. Broadcast Join với các bảng danh mục

`dim_stops` có 14.060 dòng, đủ nhỏ để gửi tới mọi executor (broadcast), tránh shuffle dữ liệu GPS lớn. Có 29 trạm xuất hiện nhiều hơn một lần trong cùng một biến thể tuyến; khi đó giữ thứ tự trạm nhỏ nhất bằng `row_number()` để phép join không nhân đôi bản ghi.

Tương tự, `dim_routes` (181 tuyến) và `dim_route_vars` (338 biến thể) được gộp thành một bảng nhỏ khóa (`route_id`, `route_var_id`) rồi broadcast để thêm thuộc tính tuyến vào cả hai bảng Gold. Khóa này duy nhất và phủ 100% biến thể xuất hiện trong `dim_stops`, nên phép join không nhân đôi hay làm mất bản ghi; trên bộ thử, tổng khách lên ở Gold khớp tổng ở `stop_visits` và không có giá trị rỗng ở các cột mới. Cột `RouteNo` được đọc dạng chuỗi để giữ số 0 đứng đầu (`01`, `03`), vì Spark tự suy kiểu sẽ đọc thành số nguyên.

## 3.5. Xử lý luồng (Structured Streaming)

### 3.5.1. Tổng quan pipeline

Hệ thống chạy hai truy vấn streaming:

- **Truy vấn A** (Kafka → `foreachBatch`): đọc topic `bus-gps-raw`, phân tích JSON, đặt watermark, khử trùng, gắn trạm bằng geofencing, rồi ghi hai nơi: (1) UPSERT vào PostgreSQL `live_bus_status`; (2) ghi nối tiếp Parquet vào `silver/live_gps`.
- **Truy vấn B** (đọc `silver/live_gps` như luồng tệp): tính tốc độ trung bình theo cửa sổ trượt 5 phút, bước trượt 1 phút, ghi vào `silver/route_speed_window`.

Chu kỳ xử lý là 5 giây. Vị trí đọc ban đầu là `latest` và trạng thái được lưu bằng checkpoint.

### 3.5.2. Watermark và khử trùng lặp

Thời gian sự kiện là cột `timestamp` trong bản tin. Watermark [2][3] đặt ở **2 phút**: bản tin đến muộn hơn ngưỡng này so với bản tin mới nhất bị coi là quá hạn. Khử trùng dùng `dropDuplicates(["vehicle_id", "trip_id", "timestamp"])`; vì khóa chứa cột thời gian sự kiện nên Spark giải phóng trạng thái khử trùng theo watermark và bộ nhớ không tăng vô hạn.

### 3.5.3. Thuật toán geofencing

Với mỗi bản tin GPS, hệ thống xác định xe đang ở gần trạm nào:

1. **Join theo tuyến:** chỉ ghép bản tin với các trạm **cùng** (`route_id`, `route_var_id`), tức trung bình khoảng 42 trạm (14.060 trạm chia cho 338 biến thể) thay vì toàn bộ 14.060 trạm. `dim_stops` được broadcast.
2. **Khoảng cách Haversine** [5] từ bản tin tới từng trạm ứng viên:

   ```
   d = 2R · asin( √( sin²(Δφ/2) + cos φ1 · cos φ2 · sin²(Δλ/2) ) ),   R = 6.371.000 m
   ```

3. **Trạm gần nhất:** chọn trạm có `d` nhỏ nhất bằng `row_number()` trên cửa sổ theo bản tin.
4. **Cờ `geo_at_stop`:** bằng 1 khi `d < 30 m`.
5. **Trạm kế tiếp** là trạm có thứ tự lớn hơn trạm gần nhất một đơn vị; tính `distance_to_next_stop_m`.
6. **Đoạn tuyến:** so khoảng cách tới trạm trước và trạm sau trạm gần nhất; xe được coi là đang nằm trong đoạn (trước, gần nhất) nếu gần trạm trước hơn, ngược lại nằm trong đoạn (gần nhất, sau).

Khóa duy nhất của một bản tin (`vehicle_id`, `trip_id`, `timestamp`) được dùng để ghép kết quả geofencing về bản tin gốc, vì cột sinh bằng `monotonically_increasing_id` không tất định nên gây lỗi khi tự join trong `foreachBatch`.

### 3.5.4. Ghi dữ liệu ra hai nơi

- **PostgreSQL:** với mỗi lô, lấy bản tin mới nhất của từng xe (tối đa một dòng mỗi xe, nên kích thước nhỏ) và thực hiện `INSERT ... ON CONFLICT (vehicle_id) DO UPDATE`, có điều kiện `WHERE timestamp cũ <= timestamp mới` để bản tin đến trễ không ghi đè dữ liệu mới hơn.
- **MinIO (Parquet):** ghi nối tiếp toàn bộ bản tin đã làm giàu, làm nguồn cho Truy vấn B và cho phân tích sau này.

### 3.5.5. Cửa sổ trượt (Truy vấn B)

Nhóm theo (cửa sổ 5 phút trượt 1 phút, `route_id`, `route_var_id`, trạm đi, trạm đến), tính tốc độ trung bình, tốc độ nhỏ nhất, số bản tin và số xe. Số xe dùng `approx_count_distinct` vì Spark Streaming không hỗ trợ `countDistinct` chính xác. Watermark 2 phút quyết định khi nào một cửa sổ được ghi ra (chế độ `append`).

Trên bộ dữ liệu thử, truy vấn này sinh ra 3.085 cửa sổ từ 6.597 bản tin. **Lưu ý quan trọng:** trong lần chạy với Docker, Truy vấn B đã gặp lỗi mất tệp trạng thái checkpoint và nguyên nhân chưa xác định được, vì vậy các số đo streaming ở mục 3.6.4 **chỉ gồm Truy vấn A** (mục 3.7).

### 3.5.6. Minh họa vận hành

![MinIO](images/minio_buckets.png)

*Hình 3.1. Các bucket `bronze`, `silver`, `gold` trên MinIO sau khi chạy pipeline.*

![Kafka UI](images/kafka_ui_bus_gps_raw.png)

*Hình 3.2. Topic `bus-gps-raw` trên Kafka UI khi simulator đang phát dữ liệu.*

![PostgreSQL](images/postgres_live_bus_status.png)

*Hình 3.3. Kết quả truy vấn bảng `live_bus_status` trong PostgreSQL: vị trí mới nhất của từng xe, được cập nhật theo thời gian thực.*

## 3.6. Đánh giá hiệu năng

### 3.6.1. Phương pháp

- **Máy đo:** 16 luồng CPU, 15,3 GB RAM, bộ nhớ driver 6 GB, Spark `local[*]`.
- **Batch:** mỗi lần đo chạy trong một tiến trình mới, ghi vào thư mục tạm rồi xóa. Thời gian đo trên đồng hồ tường, riêng "ETL" là thời gian từ lúc đọc đến lúc ghi xong Silver; "Feature Store" là toàn bộ tiến trình tạo Gold (đã gồm khởi động Spark); "Tổng" gồm cả hai tiến trình nên cao hơn tổng hai cột trên.
- **Dữ liệu:** bốn tập sinh từ simulator: S (121 MB, 1,15 triệu dòng), M (583 MB, 5,54 triệu dòng), L (1.168 MB, 11,09 triệu dòng) và XL (6.122 MB, 58,19 triệu dòng, 7 ngày; ứng với tập "5 GB" của kế hoạch). Ba tập S, M, L chỉ có một ngày dữ liệu.
- **Phát hiện về độ nhiễu:** lần đo đầu chạy tuần tự từng cấu hình cho thấy cùng một cấu hình nền có thời gian ETL từ khoảng 16 đến 27 giây tùy thời điểm đo. Do đó các thí nghiệm tinh chỉnh được **đo lại với thứ tự chạy xáo trộn**, mỗi cấu hình 4 lần, và báo cáo `trung bình ± độ lệch chuẩn`. Chênh lệch nhỏ hơn độ lệch chuẩn không được coi là có ý nghĩa.

### 3.6.2. Khả năng mở rộng theo kích thước dữ liệu (batch)

| Tập | Dữ liệu (MB) | Số dòng | ETL (s) | Feature Store (s) | Tổng (s) | Thông lượng ETL (MB/s) | Thông lượng ETL (dòng/s) |
|---|---|---|---|---|---|---|---|
| S | 120,79 | 1.154.528 | 10,40 | 16,63 | 32,25 | 11,61 | 110.962 |
| M | 582,58 | 5.543.717 | 16,10 | 19,82 | 41,20 | 36,19 | 344.384 |
| L | 1.167,74 | 11.090.366 | 25,26 | 22,26 | 52,80 | 46,24 | 439.114 |
| XL | 6.122,41 | 58.186.004 | 100,22 | 46,28 | 154,69 | 61,09 | 580.586 |

![Thời gian xử lý batch theo kích thước dữ liệu](../results/figures/batch_scale.png)

*Hình 3.4. Thời gian xử lý batch theo kích thước dữ liệu (tập S, M, L, XL; trục hoành là kích thước dữ liệu).*

Các tập S, M, L được đo 4 lần mỗi tập, tập XL (7 ngày dữ liệu, 6,1 GB) được đo 2 lần; bảng ghi giá trị trung bình.

**Nhận xét:**

- Từ S đến XL, dữ liệu tăng 50,7 lần nhưng thời gian ETL chỉ tăng 9,6 lần và tổng thời gian tăng 4,8 lần: Spark mở rộng **dưới tuyến tính** trong toàn dải đã đo. Riêng từ L sang XL (dữ liệu tăng 5,2 lần), ETL tăng 4,0 lần và tổng thời gian tăng 2,9 lần.
- Thời gian ETL xấp xỉ **8 giây cố định cộng khoảng 0,015 giây cho mỗi MB** (ước lượng thô từ ba đoạn: 0,0123 giây/MB từ S sang M, 0,0157 từ M sang L, 0,0151 từ L sang XL). Độ dốc gần như không đổi ở các đoạn lớn, tức là chưa thấy dấu hiệu chậm đột biến khi dữ liệu tăng. Mô hình này, xây từ ba điểm S, M, L, dự đoán ETL của XL trong khoảng 85 đến 105 giây và kết quả đo là 100,2 giây. Phần cố định thể hiện chi phí lập kế hoạch, khởi tạo tác vụ và ghi các tệp Parquet theo phân vùng (giả thuyết, chưa kiểm chứng bằng Spark UI).
- Vì có phần cố định nên thông lượng hiệu dụng tăng theo kích thước tập (từ 11,6 lên 61,1 MB/s), và con số đại diện nhất là của tập XL: khoảng **580 nghìn dòng/giây, 61 MB/s** (đã gồm phần cố định). Thông lượng biên giữa L và XL là khoảng 66 MB/s, tức khoảng 630 nghìn dòng/giây.
- Thời gian Feature Store tăng từ 16,6 giây (tập S) lên 46,3 giây (tập XL), tức gấp 2,8 lần trong khi dữ liệu gấp 50,7 lần; xấp xỉ **17 giây cố định cộng 0,005 giây cho mỗi MB**. Ở các tập nhỏ nó trông gần như phẳng vì phần cố định chiếm ưu thế. Trên tập XL, tổng thời gian cho cả hai công đoạn là 154,7 giây (khoảng 2,6 phút) cho 58,2 triệu bản ghi.
- Chưa kiểm tra bằng Spark UI xem trên tập XL có xảy ra tràn bộ nhớ ra đĩa (spill) hay không, nên chưa kết luận về nguyên nhân của độ dốc.

### 3.6.3. Ảnh hưởng của cấu hình (tập M, 583 MB, 4 lần chạy xáo trộn)

**Số phân vùng shuffle**

| `shuffle.partitions` | ETL (s) | Feature Store (s) | Tổng (s) | Silver (MB) |
|---|---|---|---|---|
| 4 | 17,9 ± 0,3 | 18,8 ± 0,5 | 42,3 ± 0,6 | 121,95 |
| 8 | 15,8 ± 0,7 | 21,1 ± 4,7 | 42,4 ± 5,7 | 123,67 |
| 16 | 16,5 ± 3,6 | 20,0 ± 2,2 | 41,9 ± 6,0 | 124,87 |
| 64 | 19,4 ± 5,5 | 23,2 ± 5,9 | 48,1 ± 11,8 | 125,15 |
| 200 | 16,5 ± 0,1 | 20,0 ± 0,4 | 41,7 ± 0,4 | 124,94 |

![Shuffle partitions](../results/figures/batch_shuffle.png)

*Hình 3.5. Tổng thời gian theo số phân vùng shuffle (tập M).*

Tổng thời gian của các giá trị 4, 8, 16 và 200 gần như bằng nhau (41,7 đến 42,4 giây); riêng 64 có độ lệch chuẩn lớn (11,8 giây). **Không có khác biệt đo được** giữa các giá trị.

**Broadcast Join**

| Broadcast | ETL (s) | Feature Store (s) | Tổng (s) |
|---|---|---|---|
| Tắt | 18,5 ± 4,8 | 22,6 ± 3,5 | 46,7 ± 8,7 |
| Bật | 17,5 ± 3,2 | 20,8 ± 3,6 | 43,6 ± 6,9 |

![Broadcast](../results/figures/batch_broadcast.png)

*Hình 3.6. Broadcast Join bật và tắt (tập M).*

Chênh lệch nhỏ hơn độ lệch chuẩn nên **không kết luận được**. Giả thuyết giải thích (chưa kiểm chứng): `dim_stops` chỉ 14 nghìn dòng nên cả broadcast lẫn sort-merge join đều rẻ, và Batch ETL không có phép join nào nên không bị ảnh hưởng.

**Caching Silver**

| Cache | ETL (s) | Feature Store (s) | Tổng (s) |
|---|---|---|---|
| Tắt | 16,1 ± 0,2 | 19,3 ± 0,3 | 40,6 ± 0,3 |
| Bật | 15,9 ± 0,2 | 22,1 ± 0,1 | 43,2 ± 0,2 |

![Cache](../results/figures/batch_cache.png)

*Hình 3.7. Caching tầng Silver bật và tắt (tập M).*

Bật cache làm Feature Store **chậm hơn khoảng 2,8 giây (14%)** và tổng chậm hơn 2,6 giây (6%), với độ lệch chuẩn rất nhỏ nên kết quả đáng tin. Cột ETL gần như bằng nhau là đúng kỳ vọng vì ETL không dùng cache. Giả thuyết (chưa kiểm chứng bằng Spark UI): Silver (khoảng 125 MB) chỉ được đọc khoảng hai lần nên chi phí nạp vào bộ nhớ lớn hơn lợi ích đọc lại.

**Codec nén Parquet** (2 lần chạy mỗi codec, chạy tuần tự)

| Codec | ETL (s) | Feature Store (s) | Tổng (s) | Silver (MB) | Tỉ lệ so với CSV (582,58 MB) |
|---|---|---|---|---|---|
| Không nén | 16,0 ± 0,2 | 19,3 ± 0,5 | 40,6 ± 0,5 | 139,26 | 4,2 lần |
| Snappy | 16,1 ± 0,1 | 19,6 ± 0,0 | 40,8 ± 0,0 | 125,15 | 4,7 lần |
| Gzip | 16,8 ± 0,2 | 19,3 ± 0,4 | 41,3 ± 0,0 | 100,23 | 5,8 lần |

![Nén](../results/figures/batch_compression.png)

*Hình 3.8. Ba codec nén Parquet (tập M).*

Gzip tạo Silver nhỏ hơn Snappy khoảng 20% với ETL chậm hơn khoảng 0,7 giây (4%). Cả ba đều nén dữ liệu CSV từ 4 đến 6 lần.

**Kết luận về cấu hình:** ở quy mô 583 MB trên một máy, số phân vùng shuffle và Broadcast Join không tạo khác biệt đo được; caching Silver gây chậm nhẹ; codec nén là đánh đổi giữa dung lượng và thời gian. Cấu hình mặc định (shuffle 64, broadcast bật, không cache, Snappy) là hợp lý.

### 3.6.4. Hiệu năng streaming

Máy phát tải đẩy bản tin GPS vào Kafka ở sáu mức tốc độ, mỗi mức 60 giây, nghỉ 30 giây giữa các mức. Mỗi bản tin có khóa duy nhất nên không bị bước khử trùng loại bỏ, và có `timestamp` theo giờ Việt Nam để đo độ trễ. Số đo gồm Truy vấn A (parse, watermark, khử trùng, geofencing, ghi Parquet lên MinIO và UPSERT PostgreSQL) với chu kỳ 5 giây.

| Tải đích (tin/s) | Tải thực (tin/s) | Số micro-batch | Tin xử lý | Xử lý mỗi batch (s) | Độ trễ chờ TB (s) | Độ trễ chờ tối đa (s) |
|---|---|---|---|---|---|---|
| 100 (khởi động) | 100,0 | 13 | 6.010 | 1,50 | 3,15 | 6 |
| 500 | 500,0 | 13 | 30.050 | 1,16 | 2,99 | 5 |
| 1.000 | 1.000,1 | 13 | 60.100 | 1,16 | 2,98 | 5 |
| 2.000 | 2.000,1 | 13 | 120.200 | 1,16 | 2,97 | 5 |
| 5.000 | 5.000,3 | 13 | 300.500 | 1,36 | 3,04 | 6 |
| 10.000 | 9.841,1 | 12 | 564.118 (*) | 1,67 | 3,80 | 7 |

(*) Máy phát gửi 591.000 tin ở mức này và tệp số đo ghi nhận đủ 591.000 tin (toàn bài đo: 1.107.860 tin gửi, 1.107.860 tin ghi nhận). Tuy nhiên micro-batch cuối (batch 83, 26.882 tin) có dấu thời gian hoàn thành muộn hơn lúc pha phát kết thúc khoảng 1.485 giây, trong khi thời gian xử lý của chính nó chỉ 1,63 giây; nghĩa là giữa batch 82 và batch 83 tiến trình bị gián đoạn khoảng 25 phút (nguyên nhân chưa xác định được; hiện tượng này khớp với việc máy hoặc WSL bị tạm dừng nhưng chưa được kiểm chứng). Vì độ trễ của batch này đến từ gián đoạn chứ không phải từ tải, báo cáo không gán nó vào mức 10.000 tin/giây; do đó cột "Tin xử lý" của hàng này là 564.118 và các số độ trễ chỉ tính trên 12 batch còn lại.

![Thông lượng và độ trễ streaming](../results/figures/stream.png)

*Hình 3.9. Thông lượng và độ trễ của Truy vấn A theo tải đầu vào.*

**Nhận xét:**

- Tổng số tin ghi nhận khớp số tin đã gửi trên toàn bài đo (1.107.860 tin, xem chú thích (*)): **không mất dữ liệu**.
- Tải tăng gấp khoảng 20 lần (từ 500 lên 9.841 tin/giây) nhưng thời gian xử lý mỗi batch chỉ tăng từ 1,16 lên 1,67 giây. Phần lớn chi phí mỗi batch là cố định (khởi tạo job, ghi tệp, UPSERT).
- Ở mức cao nhất, Spark dùng khoảng 1,67/5 ≈ 33% chu kỳ xử lý, nên **chưa tìm thấy điểm bão hòa**. Máy phát Python chỉ đạt 98,4% mức đích cao nhất, nên giới hạn của bài thử là máy phát chứ chưa phải hệ thống.
- Độ trễ chờ trung bình khoảng 3 giây gần như không phụ thuộc tải, chủ yếu do chu kỳ 5 giây (sự kiện đến ngẫu nhiên trong chu kỳ nên chờ trung bình khoảng 2,5 giây). Độ trễ đầu-cuối ước lượng bằng độ trễ chờ cộng thời gian xử lý, vào khoảng 4,1 đến 5,5 giây.
- Để so sánh với tải của bộ mô phỏng: lệnh `stream` chạy đồng thời 1.014 chuyến (338 biến thể tuyến × 3 xe); mỗi vòng lặp gửi một bản tin cho mỗi chuyến rồi nghỉ `--interval` giây (mặc định 1 giây), tức tải mặc định khoảng 1.000 tin/giây và giảm dần khi các chuyến kết thúc. Nếu mỗi chuyến gửi một bản tin mỗi 5 giây theo thời gian thực thì tải khoảng 200 tin/giây. Mức 10.000 tin/giây vì vậy gấp khoảng 10 lần tải mặc định của bộ mô phỏng và khoảng 50 lần tải thời gian thực.

### 3.6.5. Tổng kết đánh giá

Hệ thống xử lý được tập lịch sử 58 triệu dòng (6,1 GB, 7 ngày) trong khoảng 2,6 phút cho cả ETL (100 giây) và Feature Store (46 giây) trên một máy, và xử lý luồng ổn định đến gần 10.000 bản tin/giây với độ trễ đầu-cuối khoảng 5 giây. Các tham số tinh chỉnh phổ biến không tạo khác biệt lớn ở quy mô này, cho thấy nút thắt ở quy mô nhỏ nằm ở chi phí cố định hơn là ở khối lượng tính toán.

## 3.7. Hạn chế

1. **Dữ liệu giả lập hoàn toàn.** Mọi số liệu khách và thời gian di chuyển đến từ bộ mô phỏng, nên mô hình học máy sẽ học lại chính các quy luật đã lập trình (giờ cao điểm chậm hơn, kẹt xe, số khách), và độ chính xác mô hình không phản ánh dữ liệu thực.
2. **Dwell time thực tế chỉ chính xác ở batch.** Trong streaming mới chỉ đánh dấu `geo_at_stop` (xe nằm trong bán kính 30 m), chưa tính thời gian dừng vì cần trạng thái xuyên qua các micro-batch (`applyInPandasWithState`). Cờ này không đồng nghĩa với `status = AT_STOP`: trên bộ thử khoảng một phần ba bản tin đang chạy vẫn nằm trong bán kính 30 m của một trạm.
3. **Đoạn tuyến trong streaming được suy ra** từ trạm gần nhất và so sánh khoảng cách tới trạm kề, không dựa trên lịch sử các trạm đã đi qua nên có thể sai ở đoạn cong hoặc hai trạm gần nhau.
4. **Truy vấn B (cửa sổ trượt) không có trong số đo hiệu năng.** Trong lần chạy với Docker, truy vấn này gặp lỗi mất tệp trạng thái (`...state/0/7/1.delta does not exist`) và nguyên nhân chưa xác định được. Chức năng của nó đã được kiểm tra riêng ở mức dữ liệu thử.
5. **Môi trường đo là một máy duy nhất.** Spark chạy `local[*]`, Kafka, MinIO, PostgreSQL và máy phát tải cùng tranh CPU; không có chi phí mạng giữa các nút nên không đánh giá được lợi ích thật của Broadcast Join hay số phân vùng trong cụm phân tán.
6. **Độ trễ có độ phân giải 1 giây** và chưa tính đoạn từ PostgreSQL đến giao diện bản đồ.
7. **Độ nhiễu của máy đo** khá lớn ở một số cấu hình (độ lệch chuẩn tới 12 giây), nên các kết luận "không khác biệt" ở mục 3.6.3 mang tính "chưa phát hiện khác biệt vượt nhiễu", không phải khẳng định các cấu hình tương đương.
8. **Mô phỏng có thể bỏ sót trạm** nằm giữa hai điểm lộ trình thưa, vì thế đặc trưng `stops_skipped` tồn tại trong bảng ETA.
9. **Biển số xe dùng chung giữa hai chiều của một tuyến.** Trong chế độ `stream`, `vehicle_id` chỉ phụ thuộc `route_id` và số thứ tự xe (1 đến 3), nên 1.014 chuyến chạy song song chỉ có 543 biển số khác nhau (181 tuyến × 3). Bảng `live_bus_status` khóa theo `vehicle_id` nên chỉ hiển thị 543 xe và vị trí của một xe có thể nhảy qua lại giữa hai chiều. Cách khắc phục là đưa biến thể tuyến vào biển số khi sinh dữ liệu.

**Hướng phát triển:** tính dwell time trong streaming bằng trạng thái theo chuyến; chạy trên cụm nhiều nút để đánh giá lại Broadcast Join và số phân vùng; tách PostgreSQL và máy phát tải ra khỏi máy chạy Spark; điều tra lỗi checkpoint của Truy vấn B (dùng thư mục checkpoint riêng cho mỗi truy vấn) rồi đo lại cả hai truy vấn.

## 3.8. Kết luận chương

Chương này đã xây dựng pipeline xử lý phân tán trên Apache Spark theo kiến trúc Medallion: Batch ETL làm sạch dữ liệu lịch sử, Feature Store tạo hai bảng Gold phục vụ học máy, và Structured Streaming xử lý luồng GPS với watermark, khử trùng lặp, geofencing bằng Broadcast Join và Haversine, cập nhật thời gian thực vào PostgreSQL. Các phép đo cho thấy hệ thống mở rộng dưới tuyến tính theo kích thước dữ liệu và xử lý luồng ổn định đến gần 10.000 bản tin/giây trên một máy. Hai điểm kỹ thuật đáng chú ý trong quá trình triển khai là việc gom ping thành lần dừng trước khi cộng số khách (tránh phóng đại 5,2 lần) và việc chọn khóa khử trùng có `trip_id` (tránh loại nhầm bản ghi hợp lệ).

---

## Tài liệu tham khảo

[1] M. Zaharia et al., "Apache Spark: A Unified Engine for Big Data Processing," *Communications of the ACM*, vol. 59, no. 11, pp. 56–65, 2016.

[2] M. Armbrust et al., "Structured Streaming: A Declarative API for Real-Time Applications in Apache Spark," in *Proc. ACM SIGMOD International Conference on Management of Data*, 2018, pp. 601–613.

[3] Apache Software Foundation, "Structured Streaming Programming Guide," Apache Spark 3.5.0 Documentation. https://spark.apache.org/docs/3.5.0/structured-streaming-programming-guide.html

[4] Apache Software Foundation, "Performance Tuning," Spark SQL Guide, Apache Spark 3.5.0 Documentation. https://spark.apache.org/docs/3.5.0/sql-performance-tuning.html

[5] R. W. Sinnott, "Virtues of the Haversine," *Sky and Telescope*, vol. 68, no. 2, p. 159, 1984.

[6] Apache Software Foundation, "Apache Parquet Documentation." https://parquet.apache.org/docs/

[7] Apache Software Foundation, "Apache Kafka Documentation." https://kafka.apache.org/documentation/

[8] Databricks, "Medallion lakehouse architecture," Databricks Documentation.

---

## Phụ lục A. Lệnh tái lập kết quả

```bash
# Batch
python -m src.processing.batch.spark_batch_etl
python -m src.processing.batch.create_feature_store

# Streaming (hai terminal)
STREAM_METRICS_FILE=results/stream_metrics.jsonl python -u -m src.processing.streaming.spark_streaming_geofencing \
  --no-window --checkpoint-dir data/checkpoints/run_$(date +%H%M%S)
python -m src.benchmark.kafka_load_generator --rates 100,500,1000,2000,5000,10000 \
  --duration 60 --cooldown 30 --source-csv data/history/bench_S.csv

# Benchmark batch và báo cáo
python -m src.benchmark.gen_data --name S --days 1 --trips 4      # M: --trips 20, L: --trips 40
python -m src.benchmark.run_batch_benchmark --dataset S=data/history/bench_S.csv --repeats 4
python -m src.benchmark.make_report
```

## Phụ lục B. Sự cố kỹ thuật gặp phải và cách xử lý

| Sự cố | Nguyên nhân | Cách xử lý |
|---|---|---|
| `pull access denied for minio/minio` | MinIO đã gỡ image khỏi Docker Hub | Dùng image bản sao `scnd/minio-mirror` (phiên bản 2025-09-07) |
| Lỗi nạp `dim_stops` vào PostgreSQL | Mỗi câu INSERT 5.000 dòng × 18 cột = 90.000 tham số, vượt giới hạn 65.535 | Cho số dòng mỗi lần nạp tự co theo số cột |
| `INTERNAL_ERROR` khi tự join trong `foreachBatch` | Dùng `monotonically_increasing_id` (không tất định) làm khóa join | Dùng khóa tự nhiên (`vehicle_id`, `trip_id`, `timestamp`) |
| `countDistinct` không hỗ trợ trong streaming | Giới hạn của Structured Streaming | Dùng `approx_count_distinct` |
| `PATH_NOT_FOUND` khi Truy vấn B khởi động | Thư mục `live_gps` chưa tồn tại | Tạo sẵn thư mục bằng DataFrame rỗng đúng schema |
| Máy phát tải: chỉ 54/8.000 tin được xử lý | Tin cùng giây của cùng chuyến trùng khóa nên bị khử trùng | Mỗi tin có `trip_id` duy nhất; mẫu lấy rải đều toàn tệp |
| Kết quả đo batch dao động tới ~70% | Máy trôi hiệu năng theo thời gian khi chạy tuần tự | Xáo trộn thứ tự chạy, lặp 4 lần, báo cáo độ lệch chuẩn |
| Lỗi tệp trạng thái checkpoint ở Truy vấn B | Chưa xác định | Chạy `--no-window` với checkpoint mới; ghi nhận ở mục 3.7 |
| `RouteNo` `01` bị đọc thành số 1 khi join danh mục tuyến | Spark tự suy kiểu cột | Đọc CSV dạng chuỗi rồi ép kiểu thủ công từng cột cần số |

---

## Danh sách việc còn lại trước khi nộp

- [x] **Xác nhận 591.000 tin ở mức 10.000 tin/giây:** đã đối chiếu, tệp số đo đủ 1.107.860 tin; phần chênh trong bảng do batch cuối bị gián đoạn, đã ghi ở chú thích (*) mục 3.6.4.
- [ ] **Chụp ba ảnh** và đặt vào `docs/images/` đúng tên file: `minio_buckets.png` (http://localhost:9001, trang danh sách bucket), `kafka_ui_bus_gps_raw.png` (http://localhost:8085, topic `bus-gps-raw` đang có tin nhắn), `postgres_live_bus_status.png` (kết quả lệnh `SELECT ... FROM live_bus_status LIMIT 10` trong terminal). Cần bật streaming và simulator khi chụp ảnh Kafka UI.
- [ ] **Quyết định về biển số xe** (hạn chế 9 ở mục 3.7): thống nhất với người phụ trách simulator có sửa hay không. Nếu sửa thì chạy lại luồng và cập nhật mục 3.7.
- [ ] **Chạy lại Gold** sau khi áp dụng bản vá cờ giờ cao điểm và nhắn Nguyên có cột mới `rush_share`.
- [ ] **Định dạng theo mẫu của giảng viên:** tên nhóm, đánh số hình và bảng, kiểu trích dẫn. Các hình trong chương đánh số 3.1 đến 3.9; các bảng chưa có chú thích số.
- [ ] Các lời giải thích về cache, broadcast và chi phí cố định (~9 giây) được **giữ ở dạng giả thuyết** như đã ghi; nếu muốn nâng thành kết luận, quan sát Spark UI (http://localhost:4040 khi job đang chạy, tab SQL và Stages) rồi sửa lại.
