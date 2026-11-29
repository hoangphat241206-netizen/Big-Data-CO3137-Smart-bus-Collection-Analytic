"""Schema dùng chung cho các job Spark (khớp Data Contract 15 trường của simulator)."""

from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

# Schema đọc CSV lịch sử / JSON Kafka. timestamp để String rồi parse sau
# (định dạng "YYYY-MM-DD HH:MM:SS") để kiểm soát bản ghi lỗi.
GPS_RAW_SCHEMA = StructType([
    StructField("timestamp", StringType(), True),
    StructField("vehicle_id", StringType(), True),
    StructField("trip_id", StringType(), True),
    StructField("route_id", IntegerType(), True),
    StructField("route_no", StringType(), True),
    StructField("route_var_id", IntegerType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
    StructField("speed_kmh", DoubleType(), True),
    StructField("heading", DoubleType(), True),
    StructField("status", StringType(), True),
    StructField("stop_id", IntegerType(), True),
    StructField("passengers_boarding", IntegerType(), True),
    StructField("passengers_alighting", IntegerType(), True),
    StructField("passenger_load", IntegerType(), True),
])

TS_FORMAT = "yyyy-MM-dd HH:mm:ss"
VALID_STATUS = ["MOVING", "CONGESTED", "AT_STOP"]

# Khung hợp lệ (khớp TODO + test dim_stops: miền Nam VN)
LAT_RANGE = (8.5, 12.0)
LNG_RANGE = (106.0, 108.0)
SPEED_RANGE = (0.0, 100.0)
LOAD_RANGE = (0, 80)
