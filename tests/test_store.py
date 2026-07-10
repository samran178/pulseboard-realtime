from pathlib import Path

import pytest

from pulseboard.store import BoardStore, ConflictError, NotFoundError


def make_store(tmp_path: Path) -> BoardStore:
    return BoardStore(tmp_path / "test.db")


def test_create_board_and_task(tmp_path: Path) -> None:
    store = make_store(tmp_path)
    board = store.create_board("Launch")
    task = store.create_task(board["id"], "Prepare release")
    assert task.version == 1
    assert store.list_tasks(board["id"])[0].title == "Prepare release"


def test_optimistic_concurrency_rejects_stale_update(tmp_path: Path) -> None:
    store = make_store(tmp_path)
    board = store.create_board("Launch")
    task = store.create_task(board["id"], "Prepare release")
    updated = store.update_task(task.id, task.version, status="in_progress")
    assert updated.version == 2
    with pytest.raises(ConflictError):
        store.update_task(task.id, task.version, status="done")


def test_events_form_an_audit_log(tmp_path: Path) -> None:
    store = make_store(tmp_path)
    board = store.create_board("Launch")
    task = store.create_task(board["id"], "Prepare release")
    store.update_task(task.id, 1, status="review")
    events = store.recent_events(board["id"])
    assert [event["event_type"] for event in events] == ["task.created", "task.updated"]


def test_missing_board_is_rejected(tmp_path: Path) -> None:
    store = make_store(tmp_path)
    with pytest.raises(NotFoundError):
        store.create_task("missing", "Task")
