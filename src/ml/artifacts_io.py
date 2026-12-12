"""Lưu / nạp mô hình theo định dạng KHÔNG phụ thuộc phiên bản thư viện.

Dành cho: Nguyên (AI / Data Scientist)

Vì sao cần: pickle trực tiếp đối tượng pandas / sklearn chỉ mở được ở đúng phiên bản đã lưu.
Ví dụ mô hình lưu bằng pandas 3 sẽ lỗi `StringDtype.__init__()` khi mở bằng pandas 2.
Ở đây mọi thứ được đổi sang kiểu Python thuần trước khi lưu:
  - Mô hình LightGBM -> chuỗi văn bản (booster.model_to_string()), mở lại bằng lgb.Booster
  - Hồi quy tuyến tính -> hệ số (intercept, coef)
  - Bảng tra cứu pandas -> dict {cột: list giá trị} + kiểu dữ liệu
"""

import joblib
import lightgbm as lgb
import numpy as np
import pandas as pd

FORMAT_VERSION = 1


# ---------------------------------------------------------------------------
# Từng loại đối tượng
# ---------------------------------------------------------------------------
def _encode(obj):
  if isinstance(obj, lgb.LGBMModel):
    return {"__type__": "lgb", "model_str": obj.booster_.model_to_string()}
  if isinstance(obj, lgb.Booster):
    return {"__type__": "lgb", "model_str": obj.model_to_string()}
  if hasattr(obj, "coef_") and hasattr(obj, "intercept_"):  # sklearn LinearRegression
    return {"__type__": "linear", "intercept": float(obj.intercept_),
            "coef": [float(c) for c in np.ravel(obj.coef_)]}
  if isinstance(obj, pd.DataFrame):
    return {"__type__": "frame",
            "columns": {c: _py_list(obj[c]) for c in obj.columns},
            "dtypes": {c: _dtype_name(obj[c]) for c in obj.columns}}
  if isinstance(obj, dict):
    return {str(k) if not isinstance(k, (int, float)) else k: _encode(v) for k, v in obj.items()}
  if isinstance(obj, (list, tuple)):
    return [_encode(v) for v in obj]
  if isinstance(obj, (np.integer,)):
    return int(obj)
  if isinstance(obj, (np.floating,)):
    return float(obj)
  if isinstance(obj, (str, int, float, bool)) or obj is None:
    return obj
  return str(obj)


def _dtype_name(s):
  if pd.api.types.is_integer_dtype(s):
    return "int64"
  if pd.api.types.is_float_dtype(s):
    return "float64"
  return "object"


def _py_list(s):
  if pd.api.types.is_integer_dtype(s):
    return [int(v) for v in s]
  if pd.api.types.is_float_dtype(s):
    return [None if pd.isna(v) else float(v) for v in s]
  return [None if pd.isna(v) else str(v) for v in s]


class LinearModel:
  """Thay cho sklearn LinearRegression khi suy luận: y = intercept + x · coef."""

  def __init__(self, intercept, coef):
    self.intercept_ = float(intercept)
    self.coef_ = np.asarray(coef, dtype=float)

  def predict(self, x):
    return self.intercept_ + np.asarray(x, dtype=float) @ self.coef_


def _decode(obj):
  if isinstance(obj, dict):
    t = obj.get("__type__")
    if t == "lgb":
      return lgb.Booster(model_str=obj["model_str"])
    if t == "linear":
      return LinearModel(obj["intercept"], obj["coef"])
    if t == "frame":
      df = pd.DataFrame(obj["columns"])
      for c, dt in obj["dtypes"].items():
        if dt != "object":
          df[c] = df[c].astype(dt)
      return df
    return {k: _decode(v) for k, v in obj.items()}
  if isinstance(obj, list):
    return [_decode(v) for v in obj]
  return obj


# ---------------------------------------------------------------------------
# API
# ---------------------------------------------------------------------------
def save_bundle(bundle, path):
  joblib.dump({"format_version": FORMAT_VERSION, "bundle": _encode(bundle)}, path)


def load_bundle(path):
  raw = joblib.load(path)
  if isinstance(raw, dict) and raw.get("format_version") == FORMAT_VERSION:
    return _decode(raw["bundle"])
  return raw  # file định dạng cũ (pickle trực tiếp) - chỉ mở được ở đúng phiên bản đã lưu
