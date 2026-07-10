from __future__ import annotations

import asyncio
import os
from collections import defaultdict
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field

from .store import BoardStore, ConflictError, NotFoundError

BASE_DIR = Path(__file__).resolve().parent.parent
store = BoardStore(os.getenv("PULSEBOARD_DB", "pulseboard.db"))
app = FastAPI(title="PulseBoard Realtime", version="1.0.0")


class BoardInput(BaseModel):
    name: str = Field(min_length=1, max_length=80)


class TaskInput(BaseModel):
    board_id: str
    title: str = Field(min_length=1, max_length=160)
    description: str = Field(default="", max_length=2000)
    status: str = "backlog"


class TaskPatch(BaseModel):
    expected_version: int = Field(ge=1)
    title: str | None = None
    description: str | None = None
    status: str | None = None
    position: int | None = Field(default=None, ge=0)


class Hub:
    def __init__(self) -> None:
        self.connections: dict[str, set[WebSocket]] = defaultdict(set)
        self.lock = asyncio.Lock()

    async def connect(self, board_id: str, websocket: WebSocket) -> None:
        await websocket.accept()
        async with self.lock:
            self.connections[board_id].add(websocket)

    async def disconnect(self, board_id: str, websocket: WebSocket) -> None:
        async with self.lock:
            self.connections[board_id].discard(websocket)

    async def broadcast(self, board_id: str, message: dict[str, Any]) -> None:
        stale: list[WebSocket] = []
        for connection in list(self.connections[board_id]):
            try:
                await connection.send_json(message)
            except Exception:
                stale.append(connection)
        for connection in stale:
            await self.disconnect(board_id, connection)


hub = Hub()


@app.get("/")
def index() -> FileResponse:
    return FileResponse(BASE_DIR / "static" / "index.html")


@app.get("/api/boards")
def boards() -> list[dict[str, str]]:
    return store.list_boards()


@app.post("/api/boards", status_code=201)
def create_board(payload: BoardInput) -> dict[str, str]:
    return store.create_board(payload.name)


@app.get("/api/boards/{board_id}/tasks")
def tasks(board_id: str) -> list[dict[str, Any]]:
    return [task.as_dict() for task in store.list_tasks(board_id)]


@app.post("/api/tasks", status_code=201)
async def create_task(payload: TaskInput) -> dict[str, Any]:
    try:
        task = store.create_task(**payload.model_dump())
    except (ValueError, NotFoundError) as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    await hub.broadcast(task.board_id, {"type": "task.created", "task": task.as_dict()})
    return task.as_dict()


@app.patch("/api/tasks/{task_id}")
async def patch_task(task_id: str, payload: TaskPatch) -> dict[str, Any]:
    try:
        data = payload.model_dump(exclude={"expected_version"}, exclude_none=True)
        task = store.update_task(task_id, payload.expected_version, **data)
    except ConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except (ValueError, NotFoundError) as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    await hub.broadcast(task.board_id, {"type": "task.updated", "task": task.as_dict()})
    return task.as_dict()


@app.websocket("/ws/{board_id}")
async def websocket_endpoint(websocket: WebSocket, board_id: str) -> None:
    await hub.connect(board_id, websocket)
    try:
        await websocket.send_json({"type": "connected", "board_id": board_id})
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        await hub.disconnect(board_id, websocket)
