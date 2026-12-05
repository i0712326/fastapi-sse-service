"""In-memory SSE connection manager using per-client asyncio queues."""

import asyncio
import logging
from enum import Enum
from typing import Any

logger = logging.getLogger(__name__)


class DeliveryStatus(str, Enum):
    """Outcome of attempting to route a message to a specific client."""

    DELIVERED = "delivered"
    NOT_CONNECTED = "not_connected"
    QUEUE_FULL = "queue_full"


class ConnectionManager:
    """
    Tracks active SSE client connections and routes messages by client_id.

    Each connected client is assigned a dedicated bounded ``asyncio.Queue``.
    A ``None`` sentinel placed into a queue signals that the stream has been
    superseded or shut down cleanly.
    """

    def __init__(self, max_queue_size: int = 100) -> None:
        self._connections: dict[str, asyncio.Queue[dict[str, Any] | None]] = {}
        self._max_queue_size = max_queue_size

    def connect(self, client_id: str) -> asyncio.Queue[dict[str, Any] | None]:
        """
        Register a new SSE connection for ``client_id`` and return its queue.

        If ``client_id`` already had an open connection (for example, during a
        rapid browser reload before TCP teardown finishes), the previous stream
        is signaled to close via a ``None`` sentinel so resources never leak.
        """
        existing_queue = self._connections.get(client_id)
        if existing_queue is not None:
            logger.info("Replacing existing SSE connection for client_id=%s", client_id)
            try:
                existing_queue.put_nowait(None)
            except asyncio.QueueFull:
                pass

        queue: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue(
            maxsize=self._max_queue_size
        )
        self._connections[client_id] = queue
        logger.info(
            "Client connected: client_id=%s (active_clients=%d)",
            client_id,
            len(self._connections),
        )
        return queue

    def disconnect(
        self,
        client_id: str,
        queue: asyncio.Queue[dict[str, Any] | None],
    ) -> None:
        """
        Remove ``client_id`` from active connections if ``queue`` is still current.

        Checking queue identity prevents a closing stale connection from
        accidentally removing a newer reconnected session with the same ID.
        """
        if self._connections.get(client_id) is queue:
            del self._connections[client_id]
            logger.info(
                "Client disconnected: client_id=%s (active_clients=%d)",
                client_id,
                len(self._connections),
            )

    async def send_to_client(
        self,
        client_id: str,
        payload: dict[str, Any],
    ) -> DeliveryStatus:
        """
        Route ``payload`` exclusively to the queue associated with ``client_id``.

        Uses ``put_nowait`` on a bounded queue so slow or stalled clients never
        block the FastAPI event loop.
        """
        queue = self._connections.get(client_id)
        if queue is None:
            logger.warning(
                "Message routing failed — client not connected: client_id=%s",
                client_id,
            )
            return DeliveryStatus.NOT_CONNECTED

        try:
            queue.put_nowait(payload)
        except asyncio.QueueFull:
            logger.error(
                "Message queue full for client_id=%s (max_size=%d)",
                client_id,
                self._max_queue_size,
            )
            return DeliveryStatus.QUEUE_FULL

        logger.info("Queued message for client_id=%s", client_id)
        return DeliveryStatus.DELIVERED

    def is_connected(self, client_id: str) -> bool:
        """Return True if ``client_id`` currently has an active SSE stream."""
        return client_id in self._connections

    def get_active_clients(self) -> list[str]:
        """Return a snapshot list of currently connected client IDs."""
        return list(self._connections.keys())

    async def shutdown(self) -> None:
        """Signal all active SSE streams to close gracefully during app shutdown."""
        client_ids = list(self._connections.keys())
        for client_id in client_ids:
            queue = self._connections.pop(client_id, None)
            if queue is not None:
                try:
                    queue.put_nowait(None)
                except asyncio.QueueFull:
                    pass
        if client_ids:
            logger.info("Closed %d active SSE connection(s) on shutdown.", len(client_ids))


# Singleton manager instance for single-process execution
connection_manager = ConnectionManager(max_queue_size=100)
