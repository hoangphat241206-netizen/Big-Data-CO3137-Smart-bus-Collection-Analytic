import os
import time
import pandas as pd
import requests

BASE_URL = "https://apicms.ebms.vn/businfo"
HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML,"
        " like Gecko) Chrome/120.0.0.0 Safari/537.36"
    ),
    "Referer": "https://buyttphcm.com.vn/",
    "Accept": "application/json, text/plain, */*",
}

"""
[CODE CŨ]
OUTPUT_DIR = "hcm_bus_csv"
"""
# [CODE MỚI] Cập nhật đường dẫn lưu trữ Master Data chuẩn vào data/master
OUTPUT_DIR = os.path.join("data", "master")
os.makedirs(OUTPUT_DIR, exist_ok=True)


def fetch_json(url):
  try:
    res = requests.get(url, headers=HEADERS, timeout=10)
    if res.status_code == 200:
      return res.json()
    print(f"[!] HTTP {res.status_code}: {url}")
  except Exception as e:
    print(f"[X] Lỗi kết nối {url}: {e}")
  return None


def main():
  print("[1/4] Đang tải danh mục tất cả các tuyến xe buýt (getallroute)...")
  routes_data = fetch_json(f"{BASE_URL}/getallroute")
  if not routes_data:
    print("[X] Không lấy được danh sách tuyến!")
    return

  # 1. Lưu bảng danh mục tuyến: dim_routes.csv
  df_routes = pd.DataFrame(routes_data)
  df_routes.to_csv(
      f"{OUTPUT_DIR}/dim_routes.csv", index=False, encoding="utf-8-sig"
  )
  print(f"[✓] Đã lưu {len(df_routes)} tuyến vào {OUTPUT_DIR}/dim_routes.csv")

  all_vars = []
  all_stops = []
  all_paths = []

  # Lặp qua các tuyến để lấy chi tiết
  # MẸO: Nếu muốn chạy thử nhanh 15 tuyến đầu tiên, sửa dòng dưới thành: routes_data[:15]
  target_routes = routes_data
  total = len(target_routes)

  print(
      f"\n[2/4] Đang thu thập chi tiết trạm dừng & lộ trình của {total}"
      " tuyến..."
  )
  for idx, route in enumerate(target_routes, start=1):
    route_id = route.get("RouteId")
    route_no = route.get("RouteNo")
    print(f" -> [{idx}/{total}] Tuyến số {route_no} (RouteId: {route_id})")

    vars_data = fetch_json(f"{BASE_URL}/getvarsbyroute/{route_id}")
    if not vars_data:
      continue

    for v in vars_data:
      var_id = v.get("RouteVarId")
      v["RouteId"] = route_id
      v["RouteNo"] = route_no
      all_vars.append(v)

      # Lấy danh sách trạm dừng (Stops)
      stops_data = fetch_json(f"{BASE_URL}/getstopsbyvar/{route_id}/{var_id}")
      if isinstance(stops_data, list):
        for order_idx, stop in enumerate(stops_data):
          stop["RouteId"] = route_id
          stop["RouteNo"] = route_no
          stop["RouteVarId"] = var_id
          stop["StopOrder"] = order_idx
          all_stops.append(stop)

      # Lấy tọa độ lộ trình di chuyển (Paths) và làm phẳng (flatten) ra từng dòng CSV
      paths_data = fetch_json(f"{BASE_URL}/getpathsbyvar/{route_id}/{var_id}")
      if (
          isinstance(paths_data, dict)
          and "lat" in paths_data
          and "lng" in paths_data
      ):
        lats = paths_data["lat"]
        lngs = paths_data["lng"]
        for pt_order, (lat, lng) in enumerate(zip(lats, lngs)):
          all_paths.append({
              "RouteId": route_id,
              "RouteNo": route_no,
              "RouteVarId": var_id,
              "PointOrder": pt_order,
              "Lat": lat,
              "Lng": lng,
          })

      time.sleep(0.15)  # Tránh gửi request quá dồn dập

  # 2. Lưu bảng biến thể lượt đi/về: dim_route_vars.csv
  if all_vars:
    pd.DataFrame(all_vars).to_csv(
        f"{OUTPUT_DIR}/dim_route_vars.csv", index=False, encoding="utf-8-sig"
    )
    print(f"[✓] Đã lưu {OUTPUT_DIR}/dim_route_vars.csv ({len(all_vars)} dòng)")

  # 3. Lưu bảng trạm dừng: dim_stops.csv
  if all_stops:
    pd.DataFrame(all_stops).to_csv(
        f"{OUTPUT_DIR}/dim_stops.csv", index=False, encoding="utf-8-sig"
    )
    print(f"[✓] Đã lưu {OUTPUT_DIR}/dim_stops.csv ({len(all_stops)} trạm dừng)")

  # 4. Lưu bảng tọa độ lộ trình: dim_paths.csv
  if all_paths:
    pd.DataFrame(all_paths).to_csv(
        f"{OUTPUT_DIR}/dim_paths.csv", index=False, encoding="utf-8-sig"
    )
    print(
        f"[✓] Đã lưu {OUTPUT_DIR}/dim_paths.csv ({len(all_paths)} điểm tọa độ)"
    )


if __name__ == "__main__":
  main()