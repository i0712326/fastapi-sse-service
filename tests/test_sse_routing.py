"""End-to-end tests for FastAPI client-targeted SSE routing and isolation."""

import asyncio
import json
import socket
import threading
import time
import unittest

import httpx
import uvicorn

from app.main import app
from app.routes import message_routes
from app.services.connection_manager import connection_manager


def _get_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


class TestSSERoutingAndIsolation(unittest.TestCase):
    """Live Uvicorn integration tests for SSE routing, isolation, heartbeats, and cleanup."""

    def setUp(self) -> None:
        self._original_heartbeat = message_routes.HEARTBEAT_INTERVAL_SECONDS
        message_routes.HEARTBEAT_INTERVAL_SECONDS = 0.4

        port = _get_free_port()
        config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning")
        self.server = uvicorn.Server(config)
        self.thread = threading.Thread(target=self.server.run, daemon=True)
        self.thread.start()

        self.base_url = f"http://127.0.0.1:{port}"
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            try:
                resp = httpx.get(f"{self.base_url}/health", timeout=0.5)
                if resp.status_code == 200:
                    break
            except httpx.HTTPError:
                time.sleep(0.05)

    def tearDown(self) -> None:
        self.server.should_exit = True
        self.thread.join(timeout=5.0)
        message_routes.HEARTBEAT_INTERVAL_SECONDS = self._original_heartbeat

    def test_two_client_isolation_and_cleanup(self) -> None:
        async def run_scenario() -> None:
            client_a_messages: list[dict] = []
            client_b_messages: list[dict] = []
            client_b_heartbeats: list[dict] = []
            a_connected = asyncio.Event()
            b_connected = asyncio.Event()

            async def consume_sse(
                client_id: str,
                ready_event: asyncio.Event,
                received_data: list[dict],
                heartbeats: list[dict] | None = None,
            ) -> None:
                async with httpx.AsyncClient(timeout=None) as client:
                    async with client.stream(
                        "GET", f"{self.base_url}/api/events/{client_id}"
                    ) as response:
                        self.assertEqual(response.status_code, 200)
                        self.assertIn(
                            "text/event-stream", response.headers["content-type"]
                        )

                        current_event: str | None = None
                        async for line in response.aiter_lines():
                            if line.startswith("event:"):
                                current_event = line.split(":", 1)[1].strip()
                            elif line.startswith("data:"):
                                payload = json.loads(line.split(":", 1)[1].strip())
                                if current_event == "connected":
                                    ready_event.set()
                                elif current_event == "heartbeat":
                                    if heartbeats is not None:
                                        heartbeats.append(payload)
                                elif current_event is None:
                                    received_data.append(payload)
                            elif line == "":
                                current_event = None

            task_a = asyncio.create_task(
                consume_sse("client-001", a_connected, client_a_messages)
            )
            task_b = asyncio.create_task(
                consume_sse(
                    "client-002", b_connected, client_b_messages, client_b_heartbeats
                )
            )

            await asyncio.wait_for(
                asyncio.gather(a_connected.wait(), b_connected.wait()),
                timeout=3.0,
            )

            async with httpx.AsyncClient() as api_client:
                # 1. Verify both clients are active
                clients_resp = await api_client.get(f"{self.base_url}/api/clients")
                self.assertEqual(clients_resp.status_code, 200)
                self.assertEqual(
                    set(clients_resp.json()["clients"]), {"client-001", "client-002"}
                )

                # 2. Send payload strictly to client-001
                post_resp = await api_client.post(
                    f"{self.base_url}/api/send-data",
                    json={
                        "client_id": "client-001",
                        "data": {"message": "Hello Client A"},
                    },
                )
                self.assertEqual(post_resp.status_code, 200)
                self.assertEqual(post_resp.json()["status"], "delivered")

                # 3. Allow message delivery + at least one heartbeat cycle
                await asyncio.sleep(0.6)

                self.assertEqual(client_a_messages, [{"message": "Hello Client A"}])
                self.assertEqual(client_b_messages, [])
                self.assertGreaterEqual(len(client_b_heartbeats), 1)

                # 4. Verify 404 when targeting a disconnected client
                missing_resp = await api_client.post(
                    f"{self.base_url}/api/send-data",
                    json={
                        "client_id": "client-999",
                        "data": {"message": "Nobody home"},
                    },
                )
                self.assertEqual(missing_resp.status_code, 404)
                self.assertEqual(missing_resp.json()["status"], "not_connected")

                # 5. Verify 422 validation on malformed client_id
                invalid_resp = await api_client.post(
                    f"{self.base_url}/api/send-data",
                    json={
                        "client_id": "invalid client id!",
                        "data": {"message": "Bad ID"},
                    },
                )
                self.assertEqual(invalid_resp.status_code, 422)

            # 6. Disconnect both SSE streams and verify automatic server-side cleanup
            task_a.cancel()
            task_b.cancel()
            await asyncio.gather(task_a, task_b, return_exceptions=True)

            for _ in range(30):
                if not connection_manager.get_active_clients():
                    break
                await asyncio.sleep(0.05)

            self.assertEqual(connection_manager.get_active_clients(), [])

        asyncio.run(run_scenario())


if __name__ == "__main__":
    unittest.main()
