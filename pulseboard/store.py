from __future__ import annotations

import json
import sqlite3
import threading
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


class ConflictError(RuntimeError):
    """Raised when optimistic concurrency detects a stale write."""


class NotFoundError(RuntimeError):
    pass


@dataclass(frozen=True)
class Task:
    id: str
    board_id: str
    title: str
    description: str
    status: str
    position: int
    version: int
    updated_at: str

    def as_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "board_id": self.board_id,
            "title": self.title,
            "description": self.description,
            "status": self.status,
            "position": self.position,
            "version": self.version,
            "updated_at": self.updated_at,
        }


class BoardStore:
    VALID_STATUSES = {"backlog", "in_progress", "review", "done"}

    def __init__(self, database: str | Path = "pulseboard.db") -> None:
        self._database = str(database)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(self._database, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA foreign_keys = ON")
        self._conn.execute("PRAGMA journal_mode = WAL")
        self._initialize()

    def close(self) -> None:
        self._conn.close()

    def _initialize(self) -> None:
        with self._conn:
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS boards (
                    id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS tasks (
                    id TEXT PRIMARY KEY,
                    board_id TEXT NOT NULL REFERENCES boards(id) ON DELETE CASCADE,
                    title TEXT NOT NULL,
                    description TEXT NOT NULL DEFAULT '',
                    status TEXT NOT NULL,
                    position INTEGER NOT NULL,
                    version INTEGER NOT NULL DEFAULT 1,
                    updated_at TEXT NOT NULL,
                    CHECK(status IN ('backlog', 'in_progress', 'review', 'done'))
                );

                CREATE TABLE IF NOT EXISTS events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    board_id TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                """
            )

    def create_board(self, name: str) -> dict[str, str]:
        name = name.strip()
        if not name:
            raise ValueError("Board name is required")
        board = {"id": str(uuid.uuid4()), "name": name, "created_at": utc_now()}
        with self._lock, self._conn:
            self._conn.execute(
                "INSERT INTO boards(id, name, created_at) VALUES (?, ?, ?)",
                (board["id"], board["name"], board["created_at"]),
            )
        return board

    def list_boards(self) -> list[dict[str, str]]:
        rows = self._conn.execute(
            "SELECT id, name, created_at FROM boards ORDER BY created_at"
        ).fetchall()
        return [dict(row) for row in rows]

    def create_task(
        self,
        board_id: str,
        title: str,
        description: str = "",
        status: str = "backlog",
    ) -> Task:
        title = title.strip()
        if not title:
            raise ValueError("Task title is required")
        self._validate_status(status)
        task_id = str(uuid.uuid4())
        timestamp = utc_now()
        with self._lock, self._conn:
            board = self._conn.execute(
                "SELECT 1 FROM boards WHERE id = ?", (board_id,)
            ).fetchone()
            if not board:
                raise NotFoundError("Board not found")
            position = self._conn.execute(
                "SELECT COALESCE(MAX(position), -1) + 1 AS next_position "
                "FROM tasks WHERE board_id = ? AND status = ?",
                (board_id, status),
            ).fetchone()["next_position"]
            self._conn.execute(
                """
                INSERT INTO tasks(id, board_id, title, description, status, position, version, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, 1, ?)
                """,
                (task_id, board_id, title, description.strip(), status, position, timestamp),
            )
            task = self.get_task(task_id)
            self._append_event(board_id, "task.created", task.as_dict())
            return task

    def get_task(self, task_id: str) -> Task:
        row = self._conn.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()
        if not row:
            raise NotFoundError("Task not found")
        return Task(**dict(row))

    def list_tasks(self, board_id: str) -> list[Task]:
        rows = self._conn.execute(
            """
            SELECT * FROM tasks WHERE board_id = ?
            ORDER BY CASE status
                WHEN 'backlog' THEN 1 WHEN 'in_progress' THEN 2
                WHEN 'review' THEN 3 ELSE 4 END, position, updated_at
            """,
            (board_id,),
        ).fetchall()
        return [Task(**dict(row)) for row in rows]

    def update_task(
        self,
        task_id: str,
        expected_version: int,
        *,
        title: str | None = None,
        description: str | None = None,
        status: str | None = None,
        position: int | None = None,
    ) -> Task:
        if status is not None:
            self._validate_status(status)
        if title is not None and not title.strip():
            raise ValueError("Task title cannot be empty")
        with self._lock, self._conn:
            current = self.get_task(task_id)
            values = {
                "title": title.strip() if title is not None else current.title,
                "description": description.strip() if description is not None else current.description,
                "status": status if status is not None else current.status,
                "position": position if position is not None else current.position,
                "updated_at": utc_now(),
            }
            cursor = self._conn.execute(
                """
                UPDATE tasks SET title = ?, description = ?, status = ?, position = ?,
                    version = version + 1, updated_at = ?
                WHERE id = ? AND version = ?
                """,
                (
                    values["title"], values["description"], values["status"],
                    values["position"], values["updated_at"], task_id, expected_version,
                ),
            )
            if cursor.rowcount != 1:
                raise ConflictError(
                    f"Task changed since version {expected_version}; reload before saving"
                )
            updated = self.get_task(task_id)
            self._append_event(updated.board_id, "task.updated", updated.as_dict())
            return updated

    def delete_task(self, task_id: str, expected_version: int) -> None:
        with self._lock, self._conn:
            current = self.get_task(task_id)
            cursor = self._conn.execute(
                "DELETE FROM tasks WHERE id = ? AND version = ?",
                (task_id, expected_version),
            )
            if cursor.rowcount != 1:
                raise ConflictError("Task changed before deletion")
            self._append_event(current.board_id, "task.deleted", {"id": task_id})

    def recent_events(self, board_id: str, after_id: int = 0) -> list[dict[str, Any]]:
        rows = self._conn.execute(
            "SELECT * FROM events WHERE board_id = ? AND id > ? ORDER BY id LIMIT 100",
            (board_id, after_id),
        ).fetchall()
        return [
            {
                "id": row["id"],
                "event_type": row["event_type"],
                "payload": json.loads(row["payload"]),
                "created_at": row["created_at"],
            }
            for row in rows
        ]

    def _append_event(self, board_id: str, event_type: str, payload: dict[str, Any]) -> None:
        self._conn.execute(
            "INSERT INTO events(board_id, event_type, payload, created_at) VALUES (?, ?, ?, ?)",
            (board_id, event_type, json.dumps(payload), utc_now()),
        )

    @classmethod
    def _validate_status(cls, status: str) -> None:
        if status not in cls.VALID_STATUSES:
            raise ValueError(f"Invalid status: {status}")
