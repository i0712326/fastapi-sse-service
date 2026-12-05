"""REST POST ingestion and Server-Sent Events (SSE) streaming routes."""

import asyncio
import json
import logging
from collections.abc import AsyncGenerator
from datetime import datetime, timezone

from fastapi import APIRouter, Path, Request, status
from fastapi.responses import JSONResponse, StreamingResponse

from app.models.message import SendDataRequest, SendDataResponse
from app.services.connection_manager import DeliveryStatus, connection_manager

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api", tags=["SSE Messaging"])

HEARTBEAT_INTERVAL_SECONDS: float = 15.0
SSE_RETRY_MS: int = 3000


def format_sse_message(data: dict, event: str | None = None) -> str:
    """Serialize a dictionary into wire-compliant SSE frame text."""
    lines: list[str] = []
    if event:
        lines.append(f"event: {event}")
    lines.append(f"data: {json.dumps(data)}")
    return "\n".join(lines) + "\n\n"


@router.get(
    "/events/{client_id}",
    summary="Establish a client-specific SSE stream",
    response_class=StreamingResponse,
)
async def stream_client_events(
    request: Request,
    client_id: str = Path(
        ...,
        pattern=r"^[a-zA-Z0-9_-]{1,64}$",
        description="Unique identifier for the subscribing web client.",
        examples=["client-001"],
    ),
) -> StreamingResponse:
    """
    Open a persistent Server-Sent Events (SSE) stream for ``client_id``.

    - Sends an automatic reconnection interval directive (``retry: 3000``).
    - Emits an initial ``connected`` control event.
    - Streams JSON payloads pushed exclusively to ``client_id``'s queue.
    - Emits periodic ``heartbeat`` events to keep proxies and sockets alive.
    - Automatically cleans up the client queue upon disconnection.
    """
    queue = connection_manager.connect(client_id)

    async def event_generator() -> AsyncGenerator[str, None]:
        try:
            # Instruct native browser EventSource to reconnect after 3s if dropped
            yield f"retry: {SSE_RETRY_MS}\n\n"

            # Emit initial connection confirmation (named event; does not fire onmessage)
            yield format_sse_message(
                {
                    "client_id": client_id,
                    "status": "connected",
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                },
                event="connected",
            )

            while True:
                if await request.is_disconnected():
                    logger.info("Detected disconnected request for client_id=%s", client_id)
                    break

                try:
                    payload = await asyncio.wait_for(
                        queue.get(),
                        timeout=HEARTBEAT_INTERVAL_SECONDS,
                    )
                except asyncio.TimeoutError:
                    # Named heartbeat keeps connection alive without firing eventSource.onmessage
                    yield format_sse_message(
                        {"timestamp": datetime.now(timezone.utc).isoformat()},
                        event="heartbeat",
                    )
                    continue

                # None sentinel indicates graceful shutdown or superseded connection
                if payload is None:
                    logger.info("Closing SSE stream via sentinel for client_id=%s", client_id)
                    break

                # Standard unnamed SSE data frame -> triggers eventSource.onmessage in browser
                yield format_sse_message(payload)

        except asyncio.CancelledError:
            logger.info("SSE stream task cancelled for client_id=%s", client_id)
            raise
        finally:
            connection_manager.disconnect(client_id, queue)

    headers = {
        "Cache-Control": "no-cache",
        "Connection": "keep-alive",
        "X-Accel-Buffering": "no",  # Disable response buffering in Nginx/reverse proxies
    }
    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers=headers,
    )


@router.post(
    "/send-data",
    response_model=SendDataResponse,
    responses={
        200: {"model": SendDataResponse, "description": "Payload queued for target client"},
        404: {"model": SendDataResponse, "description": "Target client is not connected"},
        429: {"model": SendDataResponse, "description": "Target client queue is full"},
    },
    summary="Send JSON payload to a specific connected SSE client",
)
async def send_data(body: SendDataRequest) -> JSONResponse:
    """
    Receive JSON data and forward it exclusively to ``body.client_id`` via SSE.
    """
    delivery_status = await connection_manager.send_to_client(
        client_id=body.client_id,
        payload=body.data,
    )

    if delivery_status == DeliveryStatus.NOT_CONNECTED:
        response = SendDataResponse(
            status="not_connected",
            client_id=body.client_id,
            message=f"Client '{body.client_id}' is not currently connected.",
        )
        return JSONResponse(
            status_code=status.HTTP_404_NOT_FOUND,
            content=response.model_dump(),
        )

    if delivery_status == DeliveryStatus.QUEUE_FULL:
        response = SendDataResponse(
            status="queue_full",
            client_id=body.client_id,
            message=f"Message queue for client '{body.client_id}' is full.",
        )
        return JSONResponse(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            content=response.model_dump(),
        )

    response = SendDataResponse(
        status="delivered",
        client_id=body.client_id,
        message=f"Data forwarded to client '{body.client_id}'.",
    )
    return JSONResponse(
        status_code=status.HTTP_200_OK,
        content=response.model_dump(),
    )


@router.get(
    "/clients",
    summary="List currently connected SSE client IDs",
)
async def list_connected_clients() -> dict[str, object]:
    """Return active SSE client identifiers for diagnostics and monitoring."""
    clients = connection_manager.get_active_clients()
    return {
        "count": len(clients),
        "clients": clients,
    }
