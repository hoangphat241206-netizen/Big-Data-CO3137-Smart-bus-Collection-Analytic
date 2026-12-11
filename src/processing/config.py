"""Module config: Cấu hình kết nối cho Apache Spark (Kafka, MinIO S3A, PostgreSQL JDBC).

Dành cho: Nhật (Data Engineer 2)

Hai chế độ lưu trữ (biến môi trường STORAGE_MODE):
  - "s3a"   : đọc/ghi MinIO (s3a://bronze|silver|gold)  -> dùng khi chạy thật / trong Docker
  - "local" : đọc/ghi thư mục data/lake/<layer>          -> dùng để dev/test không cần MinIO
"""

import os
from dotenv import load_dotenv

load_dotenv()

# ---------------- Kafka ----------------
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC_RAW = os.getenv("KAFKA_TOPIC", "bus-gps-raw")

# ---------------- MinIO ----------------
# .env dùng dạng "host:port" (client `minio`); S3A cần thêm scheme http(s)://
_MINIO_HOSTPORT = os.getenv("MINIO_ENDPOINT", "localhost:9000").replace("http://", "").replace("https://", "")
MINIO_SECURE = os.getenv("MINIO_SECURE", "False").lower() in ("true", "1", "t")
MINIO_ENDPOINT = f"{'https' if MINIO_SECURE else 'http'}://{_MINIO_HOSTPORT}"
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadminpassword")

# ---------------- PostgreSQL ----------------
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_DB = os.getenv("POSTGRES_DB", "smart_bus_db")
POSTGRES_USER = os.getenv("POSTGRES_USER", "busadmin")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "buspassword")
POSTGRES_JDBC_URL = f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
POSTGRES_JDBC_PROPS = {
    "user": POSTGRES_USER,
    "password": POSTGRES_PASSWORD,
    "driver": "org.postgresql.Driver",
}

# ---------------- Data lake layout ----------------
STORAGE_MODE = os.getenv("STORAGE_MODE", "s3a").lower()  # "s3a" | "local"
LOCAL_LAKE_DIR = os.getenv("LOCAL_LAKE_DIR", os.path.join("data", "lake"))
MASTER_DIR = os.getenv("MASTER_DIR", os.path.join("data", "master"))
HISTORY_CSV = os.getenv(
    "HISTORY_CSV", os.path.join("data", "history", "fact_bus_gps_history.csv")
)

SPARK_MASTER = os.getenv("SPARK_MASTER", "local[*]")

# Connector packages (khớp Spark 3.5.0 / Scala 2.12)
SPARK_PACKAGES_S3 = ["org.apache.hadoop:hadoop-aws:3.3.4"]
SPARK_PACKAGES_KAFKA = ["org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0"]
SPARK_PACKAGES_PG = ["org.postgresql:postgresql:42.6.0"]


def layer_path(layer, name):
  """Trả về đường dẫn tầng lake: layer in {bronze, silver, gold}.

  Ví dụ: layer_path("silver", "fact_bus_gps") ->
    s3a://silver/fact_bus_gps   (mode s3a)
    data/lake/silver/fact_bus_gps (mode local)
  """
  if STORAGE_MODE == "local":
    return os.path.join(LOCAL_LAKE_DIR, layer, name)
  return f"s3a://{layer}/{name}"


def get_spark_session(
    app_name="SmartBusProcessing",
    with_kafka=False,
    with_postgres=False,
    shuffle_partitions=None,
):
  """Khởi tạo SparkSession tối ưu cho môi trường local/container.

  Args:
    with_kafka: nạp connector Kafka (cho streaming).
    with_postgres: nạp JDBC driver Postgres (cho foreachBatch -> live_bus_status).
    shuffle_partitions: ghi đè spark.sql.shuffle.partitions (mặc định 64 cho batch,
      nên hạ xuống ~8 cho streaming nhỏ).
  """
  from pyspark.sql import SparkSession

  packages = []
  if STORAGE_MODE == "s3a":
    packages += SPARK_PACKAGES_S3
  if with_kafka:
    packages += SPARK_PACKAGES_KAFKA
  if with_postgres:
    packages += SPARK_PACKAGES_PG

  # Cho phép benchmark ghi đè cấu hình bằng biến môi trường (không cần sửa code)
  shuffle_partitions = int(os.getenv("SPARK_SHUFFLE_PARTITIONS") or shuffle_partitions or 64)
  bc_mb = int(os.getenv("SPARK_BROADCAST_THRESHOLD_MB", "20"))
  bc_threshold = "-1" if bc_mb < 0 else str(bc_mb * 1024 * 1024)
  compression = os.getenv("PARQUET_COMPRESSION", "snappy")

  builder = (
      SparkSession.builder.appName(app_name)
      .master(SPARK_MASTER)
      .config("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
      .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
      .config("spark.sql.parquet.compression.codec", compression)
      # Chỉ ghi đè đúng partition được sinh ra, không xóa cả bảng
      .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
      .config("spark.sql.autoBroadcastJoinThreshold", bc_threshold)
  )
  """
  [CODE CŨ]
  if os.getenv("SPARK_DRIVER_MEMORY"):
    builder = builder.config("spark.driver.memory", os.environ["SPARK_DRIVER_MEMORY"])
  """
  # [CODE MỚI] Đặt mặc định 4g cho driver để tránh OOM khi chạy local[*] với file 5.8GB
  driver_memory = os.getenv("SPARK_DRIVER_MEMORY", "4g")
  builder = builder.config("spark.driver.memory", driver_memory)
  if packages:
    builder = builder.config("spark.jars.packages", ",".join(packages))

  if STORAGE_MODE == "s3a":
    builder = (
        builder.config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(MINIO_SECURE).lower())
        .config("spark.hadoop.fs.s3a.fast.upload", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    )

  spark = builder.getOrCreate()
  spark.sparkContext.setLogLevel("WARN")
  return spark
