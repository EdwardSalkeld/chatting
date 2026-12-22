import hashlib
import json
import sqlite3
from datetime import UTC, datetime

import pytest

from app.state import SQLiteStateStore, transcripts
from app.state.maintenance import prune_worker_diagnostics

OLD = datetime(2024, 1, 1, tzinfo=UTC)
RUN = "run:../../unsafe/🦜"


@pytest.fixture
def store(tmp_path, monkeypatch):
    monkeypatch.delenv("CHATTING_INLINE_TRANSCRIPTS", raising=False)
    return SQLiteStateStore(str(tmp_path / "worker.db"))


def write(store, text, run=RUN, phase="executor_stdout", when=OLD):
    store.append_worker_activity(
        occurred_at=when,
        task_id="task",
        run_id=run,
        phase=phase,
        summary=phase,
        detail={"stream": phase.removeprefix("executor_"), "content": text},
    )


def history(store, after=0):
    return [
        e["detail"]["content"]
        for e in store.list_worker_activity_since(task_id="task", after_id=after)
    ]


def test_file_history_survives_rollback_to_inline_writer(store, caplog):
    data = b'{"content":"first","stream":"stdout"}\n'
    file = transcripts.path(store.db_path, RUN)
    file.parent.mkdir()
    file.write_bytes(data)
    ref = [0, len(data), hashlib.sha256(data).hexdigest()]
    with sqlite3.connect(store.db_path) as db:
        db.execute(
            "INSERT INTO transcript_files(run_id,task_id) VALUES (?, 'task')", (RUN,)
        )
        db.execute(
            """INSERT INTO worker_activity_events
            (task_id,run_id,occurred_at,phase,summary,detail_json)
            VALUES ('task',?,'2024-01-01','executor_stdout','output',?)""",
            (RUN, json.dumps({"transcript": ref})),
        )
    write(store, "inline", None)
    assert history(store) == ["first", "inline"]
    file.write_bytes(data.replace(b"first", b"other"))
    assert history(store) == ["[transcript unavailable]\n", "inline"]
    assert "checksum mismatch" in caplog.text
    write(store, "done", phase="task_finished")
    with sqlite3.connect(store.db_path) as db:
        assert (
            prune_worker_diagnostics(
                db, retention_days=14, now=datetime(2025, 1, 1, tzinfo=UTC)
            )["transcript_files"]
            == 1
        )
    assert not file.exists()
