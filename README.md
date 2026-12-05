# FastAPI Client-Targeted SSE Service

A production-structured Python 3.11+ FastAPI backend that accepts JSON payloads via `POST /api/send-data` and routes them in real time to specific connected web application clients over Server-Sent Events (`GET /api/events/{client_id}`).

## Project Structure

```text
fastapi-sse-service/
├── app/
│   ├── __init__.py
│   ├── main.py
│   ├── models/
│   │   ├── __init__.py
│   │   └── message.py
│   ├── routes/
│   │   ├── __init__.py
│   │   └── message_routes.py
│   └── services/
│       ├── __init__.py
│       └── connection_manager.py
├── client/
│   └── index.html
├── tests/
│   └── test_sse_routing.py
├── requirements.txt
└── README.md
```

## Quick Start

```bash
# 1. Create and activate a virtual environment
python -m venv .venv
# Windows PowerShell:
.\.venv\Scripts\Activate.ps1
# Linux / macOS:
source .venv/bin/activate

# 2. Install dependencies
pip install -r requirements.txt

# 3. Start the FastAPI server (single worker for in-memory routing)
uvicorn app.main:app --host 0.0.0.0 --port 8000 --reload
```

Open two browser tabs to verify isolated SSE routing:
- Client A: `http://localhost:8000/?client_id=client-001`
- Client B: `http://localhost:8000/?client_id=client-002`

## cURL Testing

Subscribe as `client-001`:
```bash
curl -N -H "Accept: text/event-stream" http://localhost:8000/api/events/client-001
```

Send a message to `client-001`:
```bash
curl -X POST http://localhost:8000/api/send-data \
  -H "Content-Type: application/json" \
  -d '{"client_id": "client-001", "data": {"message": "Hello Client A"}}'
```

## Run Automated Tests

```bash
python -m unittest discover -s tests -v
```
