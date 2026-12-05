"""Tạo biểu đồ (PNG) và bảng số (Markdown) cho Chương 3 từ kết quả benchmark.

  python -m src.benchmark.make_report
Đầu ra: results/figures/*.png và results/benchmark_report.md
(Cần: pip/uv install matplotlib pandas)
"""

import glob
import json
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

RES = "results"
FIG = os.path.join(RES, "figures")


def md_table(df, floatfmt="{:,.2f}"):
  cols = list(df.columns)
  out = ["| " + " | ".join(map(str, cols)) + " |", "|" + "|".join(["---"] * len(cols)) + "|"]
  for r in df.astype(object).itertuples(index=False):
    cells = [floatfmt.format(v) if isinstance(v, float) else (f"{v:,}" if isinstance(v, int) else str(v)) for v in r]
    out.append("| " + " | ".join(cells) + " |")
  return "\n".join(out)


def bar(ax_labels, vals, title, ylabel, path, color="#378ADD"):
  fig, ax = plt.subplots(figsize=(6, 3.6))
  b = ax.bar(ax_labels, vals, color=color)
  ax.bar_label(b, fmt="%.1f", fontsize=9)
  ax.set_title(title); ax.set_ylabel(ylabel); ax.grid(axis="y", alpha=0.3)
  fig.tight_layout(); fig.savefig(path, dpi=150); plt.close(fig)


def batch_report(lines):
  path = os.path.join(RES, "batch_benchmark.csv")
  if not os.path.exists(path):
    lines.append("_Chưa có `results/batch_benchmark.csv` (chạy run_batch_benchmark trước)._\n")
    return
  df = pd.read_csv(path)
  g = df.groupby(["experiment", "dataset", "input_mb", "param", "value"], as_index=False).agg(
      runs=("repeat", "count"), etl_s=("etl_seconds", "mean"), fs_s=("feature_store_seconds", "mean"),
      total_s=("total_seconds", "mean"), total_sd=("total_seconds", "std"),
      etl_sd=("etl_seconds", "std"), fs_sd=("feature_store_seconds", "std"),
      rows_out=("rows_out", "first"), silver_mb=("silver_mb", "mean"))
  g[["total_sd", "etl_sd", "fs_sd"]] = g[["total_sd", "etl_sd", "fs_sd"]].fillna(0.0)
  g["value"] = g["value"].astype(str)
  g["throughput_MBps"] = g["input_mb"] / g["etl_s"]
  g["throughput_rows_s"] = g["rows_out"] / g["etl_s"]

  info = os.path.join(RES, "system_info.json")
  if os.path.exists(info):
    si = json.load(open(info))
    lines.append(f"**Cấu hình máy đo:** {si.get('cpu_count')} luồng CPU, {si.get('ram_gb')} GB RAM, "
                 f"Python {si.get('python')}, driver memory: {si.get('spark_driver_memory')}.\n")

  s = g[g.experiment == "scale"].sort_values("input_mb")
  if len(s):
    lines.append("### 1. Khả năng mở rộng theo kích thước dữ liệu\n")
    lines.append(md_table(s[["dataset", "input_mb", "rows_out", "etl_s", "fs_s", "total_s",
                             "throughput_MBps", "throughput_rows_s"]].rename(columns={
        "input_mb": "Dữ liệu (MB)", "rows_out": "Số dòng", "etl_s": "ETL (s)",
        "fs_s": "Feature Store (s)", "total_s": "Tổng (s)",
        "throughput_MBps": "Thông lượng ETL (MB/s)", "throughput_rows_s": "Thông lượng ETL (dòng/s)"})))
    fig, ax = plt.subplots(figsize=(6, 3.6))
    ax.plot(s.input_mb, s.total_s, "o-", label="Tổng (ETL + Feature Store)")
    ax.plot(s.input_mb, s.etl_s, "s--", label="Chỉ ETL")
    ax.set_xlabel("Kích thước dữ liệu (MB)"); ax.set_ylabel("Thời gian (giây)")
    ax.set_title("Thời gian xử lý batch theo kích thước dữ liệu"); ax.legend(); ax.grid(alpha=0.3)
    fig.tight_layout(); fig.savefig(os.path.join(FIG, "batch_scale.png"), dpi=150); plt.close(fig)
    lines.append("\n![scale](figures/batch_scale.png)\n")

  def tuning(exp, title, fname, xlabel):
    t = g[g.experiment == exp]
    if not len(t):
      return
    ds = t.dataset.iloc[0]
    if exp == "shuffle":
      t = t.assign(k=t.value.astype(int)).sort_values("k")
    lines.append(f"### {title} (tập `{ds}`, {t.input_mb.iloc[0]:.0f} MB)\n")
    t = t.assign(total_pm=t.apply(lambda r: f"{r.total_s:.1f} ± {r.total_sd:.1f}", axis=1),
                 etl_pm=t.apply(lambda r: f"{r.etl_s:.1f} ± {r.etl_sd:.1f}", axis=1),
                 fs_pm=t.apply(lambda r: f"{r.fs_s:.1f} ± {r.fs_sd:.1f}", axis=1))
    lines.append(md_table(t[["value", "runs", "etl_pm", "fs_pm", "total_pm", "silver_mb"]].rename(columns={
        "value": xlabel, "runs": "Số lần chạy", "etl_pm": "ETL (s)", "fs_pm": "Feature Store (s)",
        "total_pm": "Tổng (s)", "silver_mb": "Dung lượng Silver (MB)"})))
    lines.append("\n_Giá trị dạng `trung bình ± độ lệch chuẩn` giữa các lần chạy; chênh lệch nhỏ hơn "
                 "độ lệch chuẩn thì không kết luận được cấu hình nào tốt hơn._")
    bar(list(t.value), list(t.total_s), title, "Tổng thời gian (giây)", os.path.join(FIG, fname))
    lines.append(f"\n![{exp}](figures/{fname})\n")

  tuning("shuffle", "2. Ảnh hưởng của số shuffle partitions", "batch_shuffle.png", "shuffle.partitions")
  tuning("broadcast", "3. Broadcast Join so với không broadcast", "batch_broadcast.png", "Broadcast")
  tuning("cache", "4. Caching tầng Silver", "batch_cache.png", "Cache")
  tuning("compression", "5. Codec nén Parquet", "batch_compression.png", "Codec")


def stream_report(lines, tail_seconds=300):
  phases_p = os.path.join(RES, "stream_phases.csv")
  files = glob.glob(os.path.join(RES, "stream_metrics*.jsonl"))
  if not os.path.exists(phases_p) or not files:
    lines.append("_Chưa có số đo streaming (`stream_phases.csv`, `stream_metrics*.jsonl`)._\n")
    return
  ph = pd.read_csv(phases_p)
  m = pd.concat([pd.read_json(f, lines=True) for f in files], ignore_index=True)
  rows = []
  ph = ph.sort_values("start_epoch").reset_index(drop=True)
  for i, p in ph.iterrows():
    # Mỗi micro-batch thuộc đúng 1 pha: từ lúc pha bắt đầu tới lúc pha kế tiếp bắt đầu
    # (pha cuối: thêm ``tail_seconds`` giây đuôi để gom các batch xử lý nốt). Đặt --cooldown đủ lớn để
    # backlog của pha trước được xử lý hết trước khi pha sau bắt đầu.
    nxt = ph.start_epoch.iloc[i + 1] if i + 1 < len(ph) else p.end_epoch + tail_seconds
    b = m[(m.ts_epoch >= p.start_epoch) & (m.ts_epoch < nxt)]
    if not len(b):
      continue
    rows.append({
        "Tải đích (tin/s)": int(p.rate_target), "Tải thực (tin/s)": float(p.rate_actual),
        "Số micro-batch": int(len(b)), "Tin xử lý": int(b.rows.sum()),
        "Thời gian xử lý TB/batch (s)": float(b.process_seconds.mean()),
        "Năng lực xử lý (tin/s)": float(b.rows.sum() / b.process_seconds.sum()),
        "Độ trễ chờ TB (s)": float(b.avg_wait_s.mean()),
        "Độ trễ chờ tối đa (s)": float(b.max_wait_s.max()),
    })
  if not rows:
    lines.append("_Không ghép được micro-batch nào vào các pha phát tải._\n")
    return
  r = pd.DataFrame(rows)
  lines.append("### 6. Streaming: thông lượng và độ trễ theo tải\n")
  lines.append("_Độ trễ chờ = từ lúc sự kiện sinh ra đến lúc micro-batch bắt đầu xử lý (độ phân giải 1 giây). "
               "Độ trễ đầu-cuối ≈ độ trễ chờ + thời gian xử lý batch._\n")
  lines.append(md_table(r))
  fig, ax = plt.subplots(1, 2, figsize=(10, 3.6))
  ax[0].plot(r["Tải thực (tin/s)"], r["Năng lực xử lý (tin/s)"], "o-")
  ax[0].plot(r["Tải thực (tin/s)"], r["Tải thực (tin/s)"], "k:", label="Tải vào")
  ax[0].set_xlabel("Tải vào (tin/s)"); ax[0].set_ylabel("Năng lực xử lý (tin/s)")
  ax[0].set_title("Thông lượng"); ax[0].legend(); ax[0].grid(alpha=0.3)
  ax[1].plot(r["Tải thực (tin/s)"], r["Độ trễ chờ TB (s)"], "o-", label="Chờ TB")
  ax[1].plot(r["Tải thực (tin/s)"], r["Độ trễ chờ tối đa (s)"], "s--", label="Chờ tối đa")
  ax[1].set_xlabel("Tải vào (tin/s)"); ax[1].set_ylabel("Giây")
  ax[1].set_title("Độ trễ"); ax[1].legend(); ax[1].grid(alpha=0.3)
  fig.tight_layout(); fig.savefig(os.path.join(FIG, "stream.png"), dpi=150); plt.close(fig)
  lines.append("\n![stream](figures/stream.png)\n")


def main():
  import argparse
  ap = argparse.ArgumentParser()
  ap.add_argument("--tail-seconds", type=int, default=300,
                  help="Số giây sau khi pha phát cuối kết thúc vẫn tính micro-batch vào pha đó")
  args = ap.parse_args()
  os.makedirs(FIG, exist_ok=True)
  lines = ["# Kết quả benchmark hiệu năng Spark\n"]
  batch_report(lines)
  stream_report(lines, args.tail_seconds)
  out = os.path.join(RES, "benchmark_report.md")
  open(out, "w", encoding="utf-8").write("\n".join(lines))
  print(f"[✓] Đã tạo {out} và biểu đồ trong {FIG}/")


if __name__ == "__main__":
  main()
