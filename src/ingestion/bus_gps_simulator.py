import csv
from datetime import datetime, timedelta
import json
import math
import os
import random
import sys
import time
import click
import pandas as pd

# ================= CẤU HÌNH MẶC ĐỊNH =================
DEFAULT_INPUT_DIR = os.path.join("data", "master")
DEFAULT_OUTPUT_CSV = os.path.join("data", "history", "fact_bus_gps_history.csv")
PING_INTERVAL_SECONDS = 5  # Chu kỳ gửi GPS: 5 giây/lần

# Cache toàn cục lưu trữ trạm dừng phân nhóm theo (route_id, var_id)
CACHED_STOPS = {}

# Khung giờ xuất bến (05:00 -> 20:30) và độ dài tối đa 1 chuyến (kể cả tuyến liên tỉnh),
# dùng để tính số xe cần cho mỗi lượt sao cho không xe nào chạy 2 chuyến cùng lúc.
SERVICE_HOURS = 15.5
MAX_TRIP_HOURS = 8.0
# =====================================================


def make_vehicle_id(route_id, var_idx, b):
  """Biển số duy nhất theo (tuyến, lượt, số thứ tự xe), vd tuyến 1 lượt 2 xe 3 -> 51B-01203.

  Bản cũ dùng chung 10 biển số cho cả 2 lượt của một tuyến, nên với nhiều chuyến/ngày
  một biển số chạy nhiều chuyến cùng lúc -> bảng live_bus_status (khóa chính vehicle_id)
  bị các chuyến ghi đè lẫn nhau. Định dạng giống bản giả lập offline của frontend (api.ts).
  """
  return f"51B-{route_id:02d}{var_idx}{b:02d}"


def fleet_size(trips_per_day):
  """Số xe mỗi lượt: chuyến thứ k dùng xe (k mod F) nên một xe chỉ được dùng lại sau
  F * (SERVICE_HOURS / trips_per_day) giờ. Chọn F để khoảng này >= MAX_TRIP_HOURS."""
  need = math.ceil(trips_per_day * MAX_TRIP_HOURS / SERVICE_HOURS)
  return min(99, max(10, need))


def var_index_map(grouped_paths):
  """Đánh số lượt trong từng tuyến 1, 2, ... (RouteVarId gốc có thể là số lớn như 211)."""
  vars_by_route = {}
  for route_id, _route_no, var_id in grouped_paths:
    vars_by_route.setdefault(route_id, set()).add(var_id)
  return {(r, v): i + 1 for r, vs in vars_by_route.items() for i, v in enumerate(sorted(vs))}


def haversine_m(lat1, lon1, lat2, lon2):
  """Tính khoảng cách mét giữa 2 tọa độ GPS."""
  R = 6371000.0
  phi1, phi2 = math.radians(lat1), math.radians(lat2)
  dphi = math.radians(lat2 - lat1)
  dlambda = math.radians(lon2 - lon1)
  a = (
      math.sin(dphi / 2.0) ** 2
      + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2.0) ** 2
  )
  return 2 * R * math.atan2(math.sqrt(a), math.sqrt(1 - a))


def calculate_bearing(lat1, lon1, lat2, lon2):
  """Tính góc hướng di chuyển của xe (0 - 360 độ)."""
  dlon = math.radians(lon2 - lon1)
  lat1, lat2 = math.radians(lat1), math.radians(lat2)
  x = math.sin(dlon) * math.cos(lat2)
  y = math.cos(lat1) * math.sin(lat2) - (
      math.sin(lat1) * math.cos(lat2) * math.cos(dlon)
  )
  return (math.degrees(math.atan2(x, y)) + 360) % 360


def is_rush_hour(dt):
  """Kiểm tra khung giờ cao điểm tại TP.HCM (7h-8h30 sáng, 16h30-18h30 chiều)."""
  time_float = dt.hour + dt.minute / 60.0
  return (7.0 <= time_float <= 8.5) or (16.5 <= time_float <= 18.5)


def load_grouped_stops(input_dir=DEFAULT_INPUT_DIR):
  """Nạp và phân nhóm trạm dừng từ dim_stops.csv theo (RouteId, RouteVarId)."""
  global CACHED_STOPS
  if CACHED_STOPS:
    return CACHED_STOPS

  stops_file = os.path.join(input_dir, "dim_stops.csv")
  if not os.path.exists(stops_file):
    return CACHED_STOPS

  df_stops = pd.read_csv(stops_file)
  grouped = {}
  for (r_id, v_id), group in df_stops.groupby(["RouteId", "RouteVarId"]):
    grouped[(r_id, v_id)] = group[[
        "StopId", "StopType", "Lat", "Lng", "StopOrder"
    ]].to_dict("records")
  CACHED_STOPS.clear()
  CACHED_STOPS.update(grouped)
  return CACHED_STOPS


def simulate_trip_pings(
    route_id, route_no, var_id, vehicle_id, trip_id, start_time, path_points
):
  """Sinh chuỗi bản tin GPS dọc theo lộ trình thực tế của 1 chuyến xe kèm dữ liệu hành khách."""
  current_time = start_time
  passenger_load = 0
  visited_stops = set()

  # Lấy danh sách trạm dừng tương ứng với tuyến và chiều
  route_stops = CACHED_STOPS.get((route_id, var_id), [])
  if not route_stops and not CACHED_STOPS:
    load_grouped_stops()
    route_stops = CACHED_STOPS.get((route_id, var_id), [])

  # Chọn ngẫu nhiên 1 đoạn trên tuyến làm "điểm đen kẹt xe" nếu vào giờ cao điểm
  congested_segment_start = int(len(path_points) * random.uniform(0.3, 0.6))
  congested_segment_end = congested_segment_start + 15

  for i in range(len(path_points) - 1):
    p1 = path_points[i]
    p2 = path_points[i + 1]

    dist_m = haversine_m(p1["Lat"], p1["Lng"], p2["Lat"], p2["Lng"])
    if dist_m < 1.0:
      continue

    # Quyết định vận tốc (km/h) dựa trên điều kiện giao thông
    if is_rush_hour(current_time) and (
        congested_segment_start <= i <= congested_segment_end
    ):
      speed_kmh = random.uniform(2.5, 6.5)  # Kẹt xe nghiêm trọng (< 5-7 km/h)
    elif is_rush_hour(current_time):
      speed_kmh = random.uniform(12.0, 22.0)  # Đông xe giờ cao điểm
    else:
      speed_kmh = random.uniform(25.0, 45.0)  # Đường thông thoáng

    speed_ms = speed_kmh / 3.6
    segment_seconds = dist_m / speed_ms
    num_steps = max(1, int(segment_seconds / PING_INTERVAL_SECONDS))
    heading = round(
        calculate_bearing(p1["Lat"], p1["Lng"], p2["Lat"], p2["Lng"]), 1
    )

    # Nội suy từng bước di chuyển nhỏ 5 giây giữa 2 điểm trên đường
    for step in range(num_steps):
      frac = step / num_steps
      # Cộng nhiễu GPS nhỏ (±5-8 mét) để giống thiết bị thật
      lat = p1["Lat"] + (p2["Lat"] - p1["Lat"]) * frac + random.gauss(0, 0.00005)
      lng = p1["Lng"] + (p2["Lng"] - p1["Lng"]) * frac + random.gauss(0, 0.00005)
      instant_speed = round(max(0.0, speed_kmh + random.uniform(-2.0, 2.0)), 2)

      yield {
          "timestamp": current_time.strftime("%Y-%m-%d %H:%M:%S"),
          "vehicle_id": vehicle_id,
          "trip_id": trip_id,
          "route_id": route_id,
          "route_no": str(route_no),
          "route_var_id": var_id,
          "latitude": round(lat, 6),
          "longitude": round(lng, 6),
          "speed_kmh": instant_speed,
          "heading": heading,
          "status": "CONGESTED" if instant_speed < 6.0 else "MOVING",
          "stop_id": -1,
          "passengers_boarding": 0,
          "passengers_alighting": 0,
          "passenger_load": passenger_load,
      }
      current_time += timedelta(seconds=PING_INTERVAL_SECONDS)

    # ==============================================================
    # Geofencing: Tìm trạm dừng gần điểm p2 (khoảng cách Haversine < 30m)
    # ==============================================================
    matched_stop = None
    for st in route_stops:
      if st["StopId"] in visited_stops:
        continue
      # Kiểm tra bounding box nhanh trước khi tính haversine (~35 mét tương ứng ~0.00035 độ)
      if abs(p2["Lat"] - st["Lat"]) < 0.00035 and abs(p2["Lng"] - st["Lng"]) < 0.00035:
        if haversine_m(p2["Lat"], p2["Lng"], st["Lat"], st["Lng"]) < 30.0:
          matched_stop = st
          break

    # Nếu xe đến trạm dừng: chuyển trạng thái sang AT_STOP và cập nhật lượng khách
    if matched_stop is not None:
      visited_stops.add(matched_stop["StopId"])
      stop_type = str(matched_stop.get("StopType", ""))

      # 1. Sinh lượng khách lên (boarding)
      if is_rush_hour(current_time) or stop_type in ["Bến xe", "Nhà chờ"]:
        passengers_boarding = random.randint(5, 15)
      else:
        passengers_boarding = random.randint(0, 4)

      # 2. Sinh lượng khách xuống (alighting) không vượt quá khách đang có
      max_alighting = min(10, passenger_load)
      passengers_alighting = random.randint(0, max_alighting) if max_alighting > 0 else 0

      # 3. Cập nhật tổng tải trọng trên xe (ràng buộc 0 <= load <= 80)
      passenger_load = min(80, max(0, passenger_load + passengers_boarding - passengers_alighting))

      # 4. Thời gian dừng trạm tỷ lệ với tổng số khách lên và xuống
      dwell_pings = 2 + int(0.25 * (passengers_boarding + passengers_alighting))

      for _ in range(dwell_pings):
        yield {
            "timestamp": current_time.strftime("%Y-%m-%d %H:%M:%S"),
            "vehicle_id": vehicle_id,
            "trip_id": trip_id,
            "route_id": route_id,
            "route_no": str(route_no),
            "route_var_id": var_id,
            "latitude": round(p2["Lat"], 6),
            "longitude": round(p2["Lng"], 6),
            "speed_kmh": 0.0,
            "heading": heading,
            "status": "AT_STOP",
            "stop_id": int(matched_stop["StopId"]),
            "passengers_boarding": passengers_boarding,
            "passengers_alighting": passengers_alighting,
            "passenger_load": passenger_load,
        }
        current_time += timedelta(seconds=PING_INTERVAL_SECONDS)


def run_batch_csv_generator(grouped_paths, num_days, trips_per_day, output_csv):
  """Ghi dữ liệu lịch sử ra file CSV quy mô lớn."""
  # Đảm bảo nạp trạm dừng trước khi sinh bản tin
  load_grouped_stops()

  fieldnames = [
      "timestamp",
      "vehicle_id",
      "trip_id",
      "route_id",
      "route_no",
      "route_var_id",
      "latitude",
      "longitude",
      "speed_kmh",
      "heading",
      "status",
      "stop_id",
      "passengers_boarding",
      "passengers_alighting",
      "passenger_load",
  ]
  # Sinh đủ num_days ngày, kết thúc đúng vào ngày hiện tại (05:00 sáng)
  today_5am = datetime.now().replace(hour=5, minute=0, second=0, microsecond=0)
  base_date = today_5am - timedelta(days=max(0, num_days - 1))
  total_rows = 0

  # Đảm bảo thư mục lưu file tồn tại
  out_dir = os.path.dirname(output_csv)
  if out_dir:
    os.makedirs(out_dir, exist_ok=True)

  var_idx = var_index_map(grouped_paths)
  n_fleet = fleet_size(trips_per_day)
  click.secho(f"[*] Bắt đầu sinh dữ liệu Batch CSV vào '{output_csv}'"
              f" ({n_fleet} xe/lượt)...", fg="cyan")
  with open(output_csv, mode="w", newline="", encoding="utf-8") as f:
    writer = csv.DictWriter(f, fieldnames=fieldnames)
    writer.writeheader()

    for day in range(num_days):
      current_day = base_date + timedelta(days=day)
      for (route_id, route_no, var_id), path_points in grouped_paths.items():
        # Mỗi lượt có đội xe riêng, đủ để không xe nào chạy 2 chuyến cùng lúc
        buses = [make_vehicle_id(route_id, var_idx[(route_id, var_id)], b)
                 for b in range(1, n_fleet + 1)]

        for trip_idx in range(trips_per_day):
          # Giờ xuất bến rải đều từ 05:00 sáng đến 20:30 tối
          dep_minutes = int((15.5 * 60 / trips_per_day) * trip_idx) + random.randint(0, 5)
          start_time = current_day + timedelta(minutes=dep_minutes)
          vehicle_id = buses[trip_idx % len(buses)]
          trip_id = f"T_{current_day.strftime('%Y%m%d')}_{route_id}_{var_id}_{trip_idx}"

          batch_buffer = list(
              simulate_trip_pings(
                  route_id,
                  route_no,
                  var_id,
                  vehicle_id,
                  trip_id,
                  start_time,
                  path_points,
              )
          )
          writer.writerows(batch_buffer)
          total_rows += len(batch_buffer)

      file_size_mb = os.path.getsize(output_csv) / (1024 * 1024)
      click.echo(
          f" -> Hoàn tất Ngày {day+1}/{num_days} | Tổng số bản tin:"
          f" {total_rows:,} | Dung lượng: {file_size_mb:.1f} MB"
      )

  click.secho(
      f"\n[✓] Hoàn tất! Đã tạo {total_rows:,} dòng dữ liệu GPS tại '{output_csv}'.",
      fg="green",
      bold=True,
  )


def run_kafka_stream_producer(grouped_paths, bootstrap_servers, topic, interval):
  """Phát trực tiếp các bản tin GPS vào Apache Kafka theo thời gian thực."""
  # Đảm bảo nạp trạm dừng trước khi sinh luồng
  load_grouped_stops()

  try:
    from kafka import KafkaProducer
  except ModuleNotFoundError:
    click.secho(
        "[X] Chưa cài đặt thư viện 'kafka-python'. Vui lòng chạy: pip install"
        " kafka-python-ng",
        fg="red",
        bold=True,
    )
    sys.exit(1)

  try:
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        # [CODE CŨ] value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        value_serializer=lambda v: json.dumps(
            v, default=lambda o: o.item() if hasattr(o, "item") else str(o)
        ).encode("utf-8"),
    )
  except Exception as e:
    click.secho(f"[X] Không thể kết nối tới Kafka tại {bootstrap_servers}: {e}", fg="red")
    sys.exit(1)

  click.secho(
      f"[*] Đang bắn luồng dữ liệu GPS vào Kafka topic '{topic}' qua"
      f" {bootstrap_servers}...",
      fg="yellow",
  )

  # Tạo danh sách các chuyến xe đang chạy song song trên tất cả các tuyến
  active_generators = []
  now = datetime.now()
  var_idx = var_index_map(grouped_paths)
  for (route_id, route_no, var_id), path_points in grouped_paths.items():
    for b in range(1, 4):  # Mỗi chiều có 3 xe đang chạy đồng thời trên đường
      # Biển số riêng theo lượt: bản cũ dùng chung cho lượt đi và lượt về nên 2 xe
      # khác nhau trùng vehicle_id và ghi đè nhau trong live_bus_status
      vehicle_id = make_vehicle_id(route_id, var_idx[(route_id, var_id)], b)
      trip_id = f"LIVE_{route_id}_{var_id}_{b}"
      offset_idx = random.randint(0, max(0, len(path_points) - 20))
      gen = simulate_trip_pings(
          route_id,
          route_no,
          var_id,
          vehicle_id,
          trip_id,
          now,
          path_points[offset_idx:],
      )
      active_generators.append(gen)

  msg_count = 0
  try:
    while active_generators:
      for gen in list(active_generators):
        try:
          ping = next(gen)
          ping["timestamp"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
          producer.send(topic, value=ping)
          msg_count += 1
        except StopIteration:
          active_generators.remove(gen)

      producer.flush()
      click.echo(
          f"[Kafka Stream] Đã gửi {msg_count:,} bản tin GPS ("
          f"{len(active_generators)} xe đang hoạt động)..."
      )
      time.sleep(interval)
  except KeyboardInterrupt:
    click.secho("\n[!] Đã dừng phát luồng dữ liệu theo yêu cầu (Ctrl+C).", fg="yellow")


def load_grouped_paths(input_dir):
  """Hàm phụ trợ đọc và phân nhóm tọa độ từ file dim_paths.csv."""
  paths_file = os.path.join(input_dir, "dim_paths.csv")
  if not os.path.exists(paths_file):
    click.secho(
        f"[X] Không tìm thấy '{paths_file}'. Hãy chạy data_ingest.py trước!",
        fg="red",
        bold=True,
    )
    sys.exit(1)

  click.echo(f"[*] Đang nạp lộ trình tọa độ từ '{paths_file}'...")
  df_paths = pd.read_csv(paths_file)
  df_paths = df_paths.sort_values(["RouteId", "RouteVarId", "PointOrder"])

  grouped_paths = {}
  for (r_id, r_no, v_id), group in df_paths.groupby(
      ["RouteId", "RouteNo", "RouteVarId"]
  ):
    grouped_paths[(r_id, r_no, v_id)] = group[["Lat", "Lng"]].to_dict("records")

  click.secho(f"[✓] Đã nạp {len(grouped_paths)} lộ trình tuyến xe buýt TP.HCM.\n", fg="green")
  return grouped_paths


# ================= GIAO DIỆN DÒNG LỆNH CLICK =================

@click.group()
def cli():
  """Hệ thống giả lập GPS Xe buýt TP.HCM (Hỗ trợ chế độ Batch CSV và Kafka Streaming)."""
  pass


@cli.command(name="batch", help="Sinh file CSV lịch sử GPS quy mô lớn phục vụ Spark Batch.")
@click.option(
    "--days",
    "-d",
    default=7,
    show_default=True,
    type=int,
    help="Số ngày cần sinh dữ liệu lịch sử.",
)
@click.option(
    "--trips",
    "-t",
    default=30,
    show_default=True,
    type=int,
    help="Số chuyến xuất bến mỗi ngày của từng tuyến.",
)
@click.option(
    "--input-dir",
    "-i",
    default=DEFAULT_INPUT_DIR,
    show_default=True,
    help="Thư mục chứa file dim_paths.csv.",
)
@click.option(
    "--output-file",
    "-o",
    default=DEFAULT_OUTPUT_CSV,
    show_default=True,
    help="Đường dẫn file CSV đích cần ghi dữ liệu.",
)
def batch_cmd(days, trips, input_dir, output_file):
  """Lệnh sinh dữ liệu Batch dạng CSV."""
  load_grouped_stops(input_dir)
  grouped_paths = load_grouped_paths(input_dir)
  run_batch_csv_generator(
      grouped_paths,
      num_days=days,
      trips_per_day=trips,
      output_csv=output_file,
  )


@cli.command(name="stream", help="Bắn luồng bản tin GPS thời gian thực vào Apache Kafka.")
@click.option(
    "--kafka-server",
    "-k",
    default="localhost:9092",
    show_default=True,
    help="Địa chỉ Kafka Bootstrap Servers.",
)
@click.option(
    "--topic",
    default="bus-gps-raw",
    show_default=True,
    help="Tên Kafka topic tiếp nhận dữ liệu.",
)
@click.option(
    "--interval",
    default=1.0,
    show_default=True,
    type=float,
    help="Khoảng nghỉ (giây) giữa các lần gửi batch bản tin.",
)
@click.option(
    "--input-dir",
    "-i",
    default=DEFAULT_INPUT_DIR,
    show_default=True,
    help="Thư mục chứa file dim_paths.csv.",
)
def stream_cmd(kafka_server, topic, interval, input_dir):
  """Lệnh phát luồng dữ liệu GPS vào Kafka."""
  load_grouped_stops(input_dir)
  grouped_paths = load_grouped_paths(input_dir)
  run_kafka_stream_producer(
      grouped_paths,
      bootstrap_servers=kafka_server,
      topic=topic,
      interval=interval,
  )


if __name__ == "__main__":
  cli()
