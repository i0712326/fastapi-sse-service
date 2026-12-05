# Implementation Plan: FastAPI Client-Targeted SSE Service

## 1. Objective & Scope

Build an asynchronous, modular **Python 3.11+ FastAPI** backend that receives JSON payloads via a single REST endpoint (`POST /api/send-data`) and forwards each payload in real time exclusively to the matching connected web client over **Server-Sent Events** (`GET /api/events/{client_id}`), using `client_id` as the routing key.

---

## 2. System Architecture

### Core Components
1. **Validation Layer (`app/models/message.py`)**
   - Pydantic v2 request and response schemas (`SendDataRequest`, `SendDataResponse`).
   - Enforces safe, non-empty `client_id` formatting (`^[a-zA-Z0-9_-]{1,64}$`) across both REST payloads and SSE path parameters.
2. **Routing & State Layer (`app/services/connection_manager.py`)**
   - `ConnectionManager` maps each active `client_id` to a dedicated bounded `asyncio.Queue(maxsize=100)`.
   - Uses `put_nowait()` to guarantee slow or stalled consumers never block the FastAPI event loop.
   - Handles rapid reconnections cleanly by pushing a `None` shutdown sentinel to any superseded queue and verifying queue object identity before removing entries on disconnect.
   - Provides a `shutdown()` hook for FastAPI's lifespan manager so open SSE streams terminate cleanly on server stop.
3. **Transport & API Layer (`app/routes/message_routes.py`)**
   - `GET /api/events/{client_id}`: Returns a `StreamingResponse` (`media_type="text/event-stream"`) with proxy-safe headers (`Cache-Control: no-cache`, `Connection: keep-alive`, `X-Accel-Buffering: no`).
   - Emits `retry: 3000` for native browser `EventSource` auto-reconnection, an initial named `connected` event, unnamed `data:` frames for routed messages (compatible with `eventSource.onmessage`), and periodic named `heartbeat` events every 15 seconds.
   - `POST /api/send-data`: Routes incoming payloads to the target `client_id` queue and returns `200 OK` (`delivered`), `404 Not Found` (`not_connected`), or `429 Too Many Requests` (`queue_full`).
   - `GET /api/clients`: Diagnostic endpoint listing active `client_id` connections.
4. **Application Entry Point (`app/main.py`)**
   - Configures structured logging, CORS middleware, lifespan startup/shutdown hooks, `/health` endpoint, and serves the interactive frontend client at `/`.
5. **Frontend Web Client (`client/index.html`)**
   - Uses the native browser `EventSource` API (`onmessage`, `onerror`, `addEventListener("connected")`, `addEventListener("heartbeat")`) with URL query support (`?client_id=...`) and a built-in `POST /api/send-data` test form.

### Message Routing Sequence

```mermaid
sequenceDiagram
    autonumber
    participant ClientA as Web Client A (client-001)
    participant ClientB as Web Client B (client-002)
    participant API as FastAPI Router (/api)
    participant CM as ConnectionManager (dict[client_id, Queue])
    participant Producer as External Producer (POST Client)

    ClientA->>API: GET /api/events/client-001
    API->>CM: connect("client-001")
    CM-->>API: Queue_A
    API-->>ClientA: 200 OK (text/event-stream)\nretry: 3000 + event: connected

    ClientB->>API: GET /api/events/client-002
    API->>CM: connect("client-002")
    CM-->>API: Queue_B
    API-->>ClientB: 200 OK (text/event-stream)\nretry: 3000 + event: connected

    Producer->>API: POST /api/send-data\n{"client_id": "client-001", "data": {"message": "Hello Client A"}}
    API->>CM: send_to_client("client-001", {"message": "Hello Client A"})
    CM->>CM: Lookup _connections["client-001"] -> Queue_A
    CM->>CM: Queue_A.put_nowait(payload)
    CM-->>API: DeliveryStatus.DELIVERED
    API-->>Producer: 200 OK {"status": "delivered"}

    API-->>ClientA: data: {"message": "Hello Client A"}\n\n
    Note over ClientB: Queue_B untouched — Client B receives nothing
```

---

## 3. Directory & File Plan

```text
fastapi-sse-service/
├── app/
│   ├── __init__.py
│   ├── main.py                  # FastAPI app, CORS, lifespan shutdown, /health, /
│   ├── models/
│   │   ├── __init__.py
│   │   └── message.py           # Pydantic request/response models & ID validation
│   ├── routes/
│   │   ├── __init__.py
│   │   └── message_routes.py    # GET /api/events/{client_id}, POST /api/send-data
│   └── services/
│       ├── __init__.py
│       └── connection_manager.py # Per-client bounded asyncio.Queue registry
├── client/
│   └── index.html               # Native EventSource UI & interactive POST tester
├── tests/
│   └── test_sse_routing.py      # Live Uvicorn end-to-end isolation & cleanup tests
├── IMPLEMENTATION_PLAN.md       # Architectural & implementation blueprint
├── requirements.txt             # Python dependencies
└── README.md                    # Setup, execution, and testing documentation
```

---

## 4. API Contract Specification

### `GET /api/events/{client_id}`
- **Path Parameter:** `client_id` (`string`, regex `^[a-zA-Z0-9_-]{1,64}$`)
- **Response:** `200 OK` (`Content-Type: text/event-stream`)
- **SSE Frame Types:**
  - Reconnect policy: `retry: 3000\n\n`
  - Connection confirmation: `event: connected\ndata: {"client_id": "...", "status": "connected", "timestamp": "..."}\n\n`
  - Routed data message: `data: {"message": "Hello Client"}\n\n`
  - Keep-alive heartbeat: `event: heartbeat\ndata: {"timestamp": "..."}\n\n`

### `POST /api/send-data`
- **Request Body:**
  ```json
  {
    "client_id": "client-001",
    "data": {
      "message": "Hello Client"
    }
  }
  ```
- **Responses:**
  - `200 OK`: `{"status": "delivered", "client_id": "client-001", "message": "..."}`
  - `404 Not Found`: `{"status": "not_connected", "client_id": "client-001", "message": "..."}`
  - `429 Too Many Requests`: `{"status": "queue_full", "client_id": "client-001", "message": "..."}`
  - `422 Unprocessable Entity`: Invalid JSON structure or invalid `client_id` format.

---

## 5. Implementation Steps

1. **Environment & Project Scaffolding**
   - Verify Python 3.11+ runtime, FastAPI, Uvicorn, Pydantic v2, and HTTPX availability.
   - Establish modular package layout under `app/`, `client/`, and `tests/`.
2. **Data Models & SSE Connection Manager**
   - Implement `SendDataRequest`, `SendDataResponse`, and `validate_client_id_format` in `app/models/message.py`.
   - Implement `ConnectionManager` and `DeliveryStatus` in `app/services/connection_manager.py` with bounded `asyncio.Queue`, non-blocking `put_nowait`, queue-identity disconnect safety, and graceful shutdown signaling.
3. **SSE & REST Endpoints + FastAPI App**
   - Implement `stream_client_events`, `send_data`, and `list_connected_clients` in `app/routes/message_routes.py`.
   - Wire lifespan context manager, CORS middleware, static demo serving, and `/health` in `app/main.py`.
4. **Browser Client & Documentation**
   - Build `client/index.html` using native `EventSource` (`onmessage`, `onerror`, named event listeners).
   - Author `requirements.txt` and `README.md`.
5. **Verification & End-to-End Testing**
   - Execute `tests/test_sse_routing.py` against a live Uvicorn instance verifying:
     - Concurrent `client-001` and `client-002` SSE subscriptions.
     - Strict message isolation (`client-001` receives payload; `client-002` receives zero data messages).
     - Periodic `heartbeat` delivery.
     - `404` on offline `client_id` and `422` on malformed input.
     - Automatic server-side connection cleanup upon client disconnect.

---

## 6. Reliability, Error Handling & Production Readiness

| Concern | Design Mitigation |
| :--- | :--- |
| **Event Loop Non-Blocking** | All endpoints are `async def`; queue writes use `put_nowait()`; SSE generator awaits `asyncio.wait_for(queue.get(), timeout=15.0)`. |
| **Memory Leak Prevention** | Bounded `asyncio.Queue(maxsize=100)` caps memory per client; `finally:` block guarantees `disconnect()` runs on `CancelledError` or TCP close. |
| **Reconnect Race Safety** | Reconnecting with an existing `client_id` sends a `None` sentinel to close the stale generator, and `disconnect()` checks `is queue` identity before deletion. |
| **Multi-Worker Scaling** | In-memory `dict` works for a single Uvicorn worker (`--workers 1`). For multiple workers or horizontal pods, back `ConnectionManager` with **Redis Pub/Sub** (`PUBLISH sse:client:{client_id}` / per-client `SUBSCRIBE`). |
| **Authentication & Security** | Authenticate `EventSource` via `HttpOnly`, `Secure`, `SameSite` cookies or short-lived signed stream tickets, verifying the caller owns `client_id`; protect `POST /api/send-data` with API keys, mTLS, or service JWTs. |
| **Reverse Proxy Buffering** | Sends `X-Accel-Buffering: no` and `Cache-Control: no-cache`, paired with 15s heartbeats to keep Nginx/ALB connections open. |
