"""FastAPI Backend Main Application.

Dành cho: Minh (Software Engineer)
Chạy server: uvicorn src.backend.main:app --reload --port 8000
"""

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from src.backend.database import check_db_connection
from src.backend.routers import analytics, routes, stops

app = FastAPI(
    title="Smart Bus Analytics REST API",
    description=(
        "Hệ thống Backend phục vụ tra cứu lộ trình, vị trí xe trực tiếp, "
        "dự đoán ETA & hành khách, phân tích lưu lượng và giám sát hiệu năng Spark."
    ),
    version="1.1.0",
)

# Cấu hình CORS cho phép Frontend truy cập
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Đăng ký các Router
app.include_router(routes.router)
app.include_router(stops.router)
app.include_router(analytics.router)


@app.get("/", tags=["Health"])
def root():
  return {
      "project": "Smart Bus Collection & Analytics",
      "status": "online",
      "version": "1.1.0",
      "docs_url": "/docs",
  }


@app.get("/health", tags=["Health"])
def health_check():
  db_ok = check_db_connection()
  return {
      "status": "healthy" if db_ok else "degraded",
      "database": "connected" if db_ok else "disconnected",
  }
