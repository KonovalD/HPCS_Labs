from fastapi import APIRouter

from app.api.v1.endpoints import health, metrics, surgery_queue, tasks

api_router = APIRouter()
api_router.include_router(health.router)
api_router.include_router(metrics.router)
api_router.include_router(surgery_queue.router)
api_router.include_router(tasks.router)
