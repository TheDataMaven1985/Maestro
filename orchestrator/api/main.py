"""
api/main.py
FastAPI application entry point for the Orchestrator API server.
"""
from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from prometheus_client import make_asgi_app

from api.routers import pipelines, runs, backfill
from common.database import create_pool, close_pool
from common.observability import configure_logging, get_logger
from common.queue import TaskQueue
from common.settings import APISettings

logger = get_logger(__name__)
settings = APISettings()


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Manage startup/shutdown of shared resources."""
    configure_logging("api-server", log_level=settings.log_level, json_logs=settings.json_logs)
    await create_pool(settings.database_url)
    queue = TaskQueue(settings.redis_url)
    await queue.connect()
    app.state.queue = queue
    logger.info("API server started")
    yield
    await queue.close()
    await close_pool()
    logger.info("API server shutdown")


def create_app() -> FastAPI:
    app = FastAPI(
        title="Orchestrator API",
        description="Internal data workflow orchestration platform",
        version="1.0.0",
        lifespan=lifespan,
        docs_url="/docs",
        redoc_url="/redoc",
    )

    # CORS
    app.add_middleware(
        CORSMiddleware,
        allow_origins=settings.cors_origins,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    # Mount Prometheus metrics endpoint
    metrics_app = make_asgi_app()
    app.mount("/metrics", metrics_app)

    # Routers
    app.include_router(pipelines.router, prefix="/api/v1/pipelines", tags=["Pipelines"])
    app.include_router(runs.router, prefix="/api/v1/runs", tags=["Runs"])
    app.include_router(backfill.router, prefix="/api/v1/backfill", tags=["Backfill"])

    @app.get("/healthz", tags=["Health"])
    async def health_check():
        return {"status": "ok"}

    return app


app = create_app()