"""Module config: Cấu hình kết nối cho Apache Spark (Kafka, MinIO S3A, PostgreSQL JDBC).

Dành cho: Nhật (Data Engineer 2)
"""

import os
from dotenv import load_dotenv

load_dotenv()

# Kafka Settings
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC_RAW = os.getenv("KAFKA_TOPIC", "bus-gps-raw")

# MinIO S3A Settings
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadminpassword")
MINIO_BUCKET_BRONZE = "s3a://bronze"
MINIO_BUCKET_SILVER = "s3a://silver"
MINIO_BUCKET_GOLD = "s3a://gold"

# PostgreSQL JDBC Settings
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_DB = os.getenv("POSTGRES_DB", "smart_bus_db")
POSTGRES_USER = os.getenv("POSTGRES_USER", "busadmin")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "buspassword")
POSTGRES_JDBC_URL = f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"


def get_spark_session(app_name="SmartBusProcessing"):
  """Khởi tạo SparkSession tối ưu cho môi trường local/container."""
  # TODO [Nhật]: Cấu hình SparkSession với connector:
  # - org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0
  # - org.apache.hadoop:hadoop-aws:3.3.4
  # - org.postgresql:postgresql:42.6.0
  pass
