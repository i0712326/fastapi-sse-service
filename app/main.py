"""FastAPI application entry point for client-targeted SSE streaming."""

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, Response

from app.routes.message_routes import router as message_router
from app.services.connection_manager import connection_manager

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)

CLIENT_HTML_PATH = Path(__file__).resolve().parent.parent / "client" / "index.html"


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
    """Manage startup and graceful shutdown of active SSE streams."""
    logger.info("Starting FastAPI SSE Service...")
    yield
    logger.info("Shutting down FastAPI SSE Service — closing active streams...")
    await connection_manager.shutdown()


app = FastAPI(
    title="FastAPI Client-Targeted SSE Service",
    description=(
        "Receives JSON payloads via POST /api/send-data and routes them in real time "
        "to specific web clients over Server-Sent Events (GET /api/events/{client_id})."
    ),
    version="1.0.0",
    lifespan=lifespan,
)

# Allow browser clients (including local file:// or separate frontend ports) to connect
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=["*"],
)

app.include_router(message_router)


@app.get("/", include_in_schema=False)
async def serve_demo_client() -> Response:
    """Serve the interactive HTML/JS SSE test client at the root URL."""
    if CLIENT_HTML_PATH.exists():
        return FileResponse(CLIENT_HTML_PATH)
    return JSONResponse(
        {
            "service": "FastAPI SSE Service",
            "docs": "/docs",
            "sse_endpoint": "/api/events/{client_id}",
            "post_endpoint": "/api/send-data",
        }
    )


@app.get("/health", tags=["Health"])
async def health_check() -> dict[str, object]:
    """Health check endpoint reporting service status and active connection count."""
    return {
        "status": "ok",
        "active_connections": len(connection_manager.get_active_clients()),
    }
