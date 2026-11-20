"""FastAPI Backend Main Application.

Dành cho: Minh (Software Engineer)
Chạy server: uvicorn src.backend.main:app --reload --port 8000
"""

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from src.backend.routers import routes, stops

app = FastAPI(
    title="Smart Bus Analytics REST API",
    description="Hệ thống Backend phục vụ tra cứu lộ trình, vị trí xe trực tiếp và kết quả dự đoán ETA & hành khách.",
    version="1.0.0",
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


@app.get("/", tags=["Health"])
def root():
  return {
      "project": "Smart Bus Collection & Analytics",
      "status": "online",
      "docs_url": "/docs",
  }


@app.get("/health", tags=["Health"])
def health_check():
  return {"status": "healthy"}
