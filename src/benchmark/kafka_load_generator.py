"""Máy phát tải cho benchmark Streaming: bắn GPS vào Kafka (hoặc ra thư mục JSON) theo tốc độ cố định.

Phát lại các dòng của một file CSV lịch sử với timestamp = bây giờ (để đo độ trễ),
mỗi tin nhắn có trip_id duy nhất (để không bị dedup loại). Mỗi mức tốc độ là một "pha";
thông tin pha ghi vào results/stream_phases.csv để make_report gắn với số đo của Spark.

Ví dụ:
  python -m src.benchmark.kafka_load_generator --rates 200,500,1000,2000 --duration 60
  python -m src.benchmark.kafka_load_generator --to-dir data/stream_in --rates 50 --duration 10   # test offline
"""

import argparse
import csv
import json
import os
import time
import uuid
from datetime import datetime
from zoneinfo import ZoneInfo

INT_FIELDS = {"route_id", "route_var_id", "stop_id", "passengers_boarding",
              "passengers_alighting", "passenger_load"}
FLOAT_FIELDS = {"latitude", "longitude", "speed_kmh", "heading"}
TS_FMT = "%Y-%m-%d %H:%M:%S"
VN_TZ = ZoneInfo("Asia/Ho_Chi_Minh")  # khớp spark.sql.session.timeZone của job streaming


def load_templates(csv_path, n):
  """Lấy ~n dòng RẢI ĐỀU toàn file (nhiều tuyến/xe khác nhau), ép đúng kiểu.

  JSON kiểu chuỗi cho trường số sẽ bị Spark from_json bỏ qua nên phải ép kiểu ở đây.
  """
  est_rows = max(1, os.path.getsize(csv_path) // 100)  # ~100 byte/dòng
  stride = max(1, est_rows // n)
  rows = []
  with open(csv_path, newline="", encoding="utf-8") as f:
    for i, r in enumerate(csv.DictReader(f)):
      if i % stride:
        continue
      for k in INT_FIELDS:
        r[k] = int(float(r[k]))
      for k in FLOAT_FIELDS:
        r[k] = float(r[k])
      rows.append(r)
      if len(rows) >= n:
        break
  if not rows:
    raise SystemExit(f"File rỗng: {csv_path}")
  return rows


def make_message(templates, seq, now_str, run_id):
  r = dict(templates[seq % len(templates)])
  r["timestamp"] = now_str
  # Mỗi tin nhắn phải có khóa (vehicle_id, trip_id, timestamp) duy nhất, nếu không bước
  # dedup của Spark sẽ loại các tin cùng giây của cùng chuyến -> đo sai thông lượng.
  r["trip_id"] = f"{r['trip_id']}#{run_id}-{seq}"
  return r


def run_phase(send, templates, rate, duration, seq0, run_id):
  tick = 0.1
  per_tick = max(1, int(rate * tick))
  start = time.time()
  seq = seq0
  nxt = time.perf_counter()
  while time.time() - start < duration:
    now_str = datetime.now(VN_TZ).strftime(TS_FMT)
    for _ in range(per_tick):
      send(make_message(templates, seq, now_str, run_id))
      seq += 1
    nxt += tick
    time.sleep(max(0.0, nxt - time.perf_counter()))
  end = time.time()
  sent = seq - seq0
  return seq, start, end, sent, sent / (end - start)


def main():
  ap = argparse.ArgumentParser()
  ap.add_argument("--rates", default="200,500,1000,2000", help="Tin/giây, cách nhau dấu phẩy")
  ap.add_argument("--duration", type=int, default=60, help="Giây mỗi mức")
  ap.add_argument("--cooldown", type=int, default=15, help="Giây nghỉ giữa các mức")
  ap.add_argument("--source-csv", default=os.path.join("data", "history", "fact_bus_gps_history.csv"))
  ap.add_argument("--templates", type=int, default=20000)
  ap.add_argument("--kafka-server", default="localhost:9092")
  ap.add_argument("--topic", default="bus-gps-raw")
  ap.add_argument("--to-dir", default=None, help="Ghi JSON ra thư mục thay vì Kafka (test offline)")
  ap.add_argument("--phases-file", default=os.path.join("results", "stream_phases.csv"))
  a = ap.parse_args()

  templates = load_templates(a.source_csv, a.templates)
  run_id = uuid.uuid4().hex[:6]

  if a.to_dir:
    os.makedirs(a.to_dir, exist_ok=True)
    buf, state = [], {"n": 0}

    def send(m):
      buf.append(json.dumps(m))
      if len(buf) >= 500:
        flush()

    def flush():
      if buf:
        with open(os.path.join(a.to_dir, f"load_{run_id}_{state['n']:06d}.json"), "w") as f:
          f.write("\n".join(buf) + "\n")
        state["n"] += 1
        buf.clear()
  else:
    from kafka import KafkaProducer  # kafka-python-ng
    producer = KafkaProducer(bootstrap_servers=a.kafka_server, linger_ms=20,
                             batch_size=64 * 1024, acks=1)

    def send(m):
      producer.send(a.topic, key=m["vehicle_id"].encode(), value=json.dumps(m).encode())

    def flush():
      producer.flush()

  os.makedirs(os.path.dirname(a.phases_file) or ".", exist_ok=True)
  new_file = not os.path.exists(a.phases_file)
  seq = 0
  rates = [int(x) for x in a.rates.split(",")]
  with open(a.phases_file, "a", newline="") as fh:
    w = csv.writer(fh)
    if new_file:
      w.writerow(["rate_target", "start_epoch", "end_epoch", "sent", "rate_actual"])
    for i, rate in enumerate(rates):
      print(f"[*] Pha {i + 1}/{len(rates)}: {rate} tin/giây trong {a.duration}s ...", flush=True)
      seq, s, e, sent, actual = run_phase(send, templates, rate, a.duration, seq, run_id)
      flush()
      w.writerow([rate, s, e, sent, round(actual, 1)]); fh.flush()
      print(f"    đã gửi {sent:,} tin (thực tế {actual:,.0f} tin/giây)", flush=True)
      if i < len(rates) - 1:
        time.sleep(a.cooldown)
  print(f"[✓] Xong. Pha ghi tại {a.phases_file}")


if __name__ == "__main__":
  main()
