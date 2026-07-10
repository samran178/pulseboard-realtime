# PulseBoard Realtime

A production-minded collaborative Kanban board that demonstrates **WebSocket fan-out, optimistic concurrency, event auditing, SQLite WAL mode, and conflict-safe updates**.

## Why this project stands out

Most portfolio task boards are CRUD demos. PulseBoard treats simultaneous edits as a real engineering problem. Every task has a version number; stale writes return HTTP `409` rather than silently overwriting another user's work. Changes are also recorded in an append-only event log.

## Features

- Realtime board updates over WebSockets
- Drag-and-drop workflow with four stages
- Optimistic concurrency control
- Append-only event audit trail
- SQLite foreign keys and WAL journaling
- Responsive dark interface with no frontend build step
- Docker image and GitHub Actions CI
- Unit tests for conflicts, storage, and audit events

## Run locally

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate
source .venv/bin/activate
pip install -r requirements.txt
uvicorn pulseboard.app:app --reload
```

Open `http://localhost:8000` in two browser windows to see realtime synchronization.

## Test

```bash
pip install -r requirements-dev.txt
pytest -q
ruff check pulseboard tests
```

## Architecture

```text
Browser UI ──REST──> FastAPI ──> BoardStore ──> SQLite
    │                    │                         │
    └──── WebSocket <────┴──── broadcast      event log
```

## API highlights

- `POST /api/boards`
- `GET /api/boards/{id}/tasks`
- `POST /api/tasks`
- `PATCH /api/tasks/{id}` with `expected_version`
- `WS /ws/{board_id}`

## Portfolio signal

This repository demonstrates realtime communication, concurrency control, domain validation, persistence design, API engineering, testing, and containerization in one compact system.
