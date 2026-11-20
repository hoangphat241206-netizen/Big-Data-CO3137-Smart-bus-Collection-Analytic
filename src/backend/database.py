"""Cấu hình kết nối cơ sở dữ liệu PostgreSQL cho FastAPI Backend.

Dành cho: Minh (Software Engineer)
"""

import os
from sqlalchemy import create_engine
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker
from dotenv import load_dotenv

load_dotenv()

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_DB = os.getenv("POSTGRES_DB", "smart_bus_db")
POSTGRES_USER = os.getenv("POSTGRES_USER", "busadmin")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "buspassword")

DATABASE_URL = (
    f"postgresql://{POSTGRES_USER}:{POSTGRES_PASSWORD}@"
    f"{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
)

engine = create_engine(DATABASE_URL)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)

Base = declarative_base()


def get_db():
  """Dependency cung cấp SQLAlchemy session cho từng request."""
  db = SessionLocal()
  try:
    yield db
  finally:
    db.close()
