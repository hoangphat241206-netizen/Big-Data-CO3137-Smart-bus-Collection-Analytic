# Thiết kế Schema tầng Medallion (Bronze / Silver / Gold)



## Tổng quan luồng

```
Bronze (thô, giữ nguyên)         Silver (sạch, chuẩn hóa)               Gold (đặc trưng cho AI)
bronze/master/dim_*.csv  ──────────────────────────────────────────────► (broadcast join)
bronze/history/*.csv ─► spark_batch_etl ─► silver/fact_bus_gps ─┬─► create_feature_store
Kafka bus-gps-raw ─► spark_streaming ─► silver/live_gps          │      ├► gold/features/gold_stop_passenger_features
                                      └► silver/route_speed_window│      └► gold/features/gold_segment_travel_time
                                                         silver/stop_visits ◄┘
```

## Bronze
| Đường dẫn | Định dạng | Ghi chú |
|---|---|---|
| `bronze/master/dim_{routes,route_vars,stops,paths}.csv` | CSV (UTF-8 BOM) | Dữ liệu danh mục cào từ API ebms.vn |
| `bronze/history/fact_bus_gps_history.csv` | CSV, 15 cột | Lịch sử GPS giả lập (~5GB), chưa làm sạch |

## Silver
### `silver/fact_bus_gps/` — Parquet Snappy, partition `date`, `route_id`
15 cột gốc (`timestamp` đã là TIMESTAMP) + `date` (DATE), `hour` (0–23), `day_of_week` (1=CN … 7=T7).

Quy tắc làm sạch (`clean_gps`): `lat ∈ [8.5,12]`, `lng ∈ [106,108]`, `speed ∈ [0,100]`,
`passenger_load ∈ [0,80]`, boarding/alighting ≥ 0, `status ∈ {MOVING, CONGESTED, AT_STOP}`,
timestamp parse được, khóa không null. Khử trùng theo **`(vehicle_id, trip_id, timestamp)`**
(không dùng `(timestamp, vehicle_id)` vì simulator chỉ có 10 xe/tuyến → cùng xe có thể chạy 2 chuyến chồng giờ).

### `silver/stop_visits/` — Parquet, partition `date`
1 dòng = 1 lần xe dừng 1 trạm trong 1 chuyến.
`trip_id, vehicle_id, route_id, route_var_id, stop_id, arrival_ts, departure_ts, dwell_seconds,
n_pings, boarding, alighting, passenger_load_after, date, hour, day_of_week`.

> Vì simulator lặp `passengers_boarding/alighting` trên **mọi** ping AT_STOP của một lần dừng
> (~4 ping/lần), bắt buộc gom về `stop_visits` trước khi cộng. Cộng thẳng sẽ phóng đại số khách ~5 lần.

### `silver/live_gps/` — Parquet (append), từ streaming
15 cột + `geo_stop_id, geo_dist_m, geo_at_stop, next_stop_id, distance_to_next_stop_m,
segment_from_stop_id, segment_to_stop_id`.
`geo_at_stop = 1` nghĩa là **trong bán kính 30 m của một trạm**, không đồng nghĩa với `status = AT_STOP`
(xe chạy ngang qua trạm vẫn có thể nằm trong bán kính).

### `silver/route_speed_window/` — Parquet (append)
Cửa sổ trượt 5 phút / bước 1 phút, watermark 2 phút, theo
`(route_id, route_var_id, segment_from_stop_id, segment_to_stop_id)`:
`window_start, window_end, avg_speed_kmh, min_speed_kmh, n_vehicles (xấp xỉ), n_pings`.
Chỉ tính các ping đang chạy (`status != AT_STOP`), nên `avg_speed_kmh`, `n_vehicles`, `n_pings` không gồm ping dừng ở trạm.

## Gold (`gold/features/`)
### `gold_stop_passenger_features` — cho mô hình khách lên/xuống
Khóa: `(stop_id, route_id, route_var_id, date, hour)`.
Đặc trưng: `sum_boarding, sum_alighting` (**nhãn**), `avg_boarding_per_visit, avg_alighting_per_visit,
avg_passenger_load, avg_dwell_seconds, n_visits, day_of_week, rush_share, is_rush_hour`,
và thuộc tính trạm: `stop_order, stop_type, zone, route_count`.

### `gold_segment_travel_time` — cho mô hình ETA
1 dòng = 1 lần xe đi từ trạm A đến trạm B kế tiếp trong chuyến.
Nhãn: **`travel_seconds`** = giờ đến B − giờ rời A.
Đặc trưng: `distance_m` (Haversine giữa 2 trạm), `stops_skipped`, `dwell_seconds`,
`boarding_at_from, alighting_at_from, passenger_load`, `avg_speed_kmh, min_speed_kmh, congested_ratio`
(các ping đang chạy giữa 2 trạm), `from_stop_type, zone, hour, day_of_week, is_rush_hour`.

### Thuộc tính tuyến (có trong cả hai bảng Gold)
Join (broadcast) từ `dim_routes` và `dim_route_vars` theo khóa `(route_id, route_var_id)`:
`route_no` (chuỗi, giữ số 0 đứng đầu như `01`), `route_name`, `is_outbound` (1 = lượt đi, 0 = lượt về),
`route_var_distance_m` (chiều dài biến thể, mét), `route_var_running_time_min` (thời gian chạy theo kế hoạch, phút),
`start_stop_name`, `end_stop_name`.

Giờ cao điểm theo simulator: 7:00-8:30 và 16:30-18:30. `stop_visits.is_rush_hour` xét theo giờ đến trạm;
ở bảng theo giờ, `rush_share` là tỉ lệ lần dừng nằm trong khung cao điểm và `is_rush_hour = rush_share >= 0.5`.

### Cột bổ sung theo yêu cầu của mô hình
- `gold_stop_passenger_features.avg_load_before`: số khách trên xe TRƯỚC khi tới trạm = `passenger_load_after` của lần dừng
  trước trong cùng chuyến (`lag` theo `trip_id`, sắp theo `arrival_ts`; trạm đầu chuyến = 0), lấy trung bình theo giờ.
- `gold_segment_travel_time.from_stop_geo_order`, `to_stop_geo_order`: thứ tự trạm theo vị trí thật trên lộ trình
  (`dim_paths`), vì nhãn `StopOrder` của nguồn có trạm không khớp hình học và có 29 trạm lặp trong cùng biến thể.
- `stops_skipped = to_stop_geo_order - from_stop_geo_order - 1`; `is_sequential = 1` khi `stops_skipped >= 0`.
  Các đoạn `is_sequential = 0` (khoảng 0,3% trên bộ thử) là nơi thứ tự ghé trạm của bộ mô phỏng khác thứ tự hình học;
  nên loại khi huấn luyện. `distance_m` và `travel_seconds` của chúng vẫn đúng.

## Quy ước chạy
`STORAGE_MODE=s3a` (mặc định, MinIO) hoặc `STORAGE_MODE=local` (ghi vào `data/lake/<layer>/`).
