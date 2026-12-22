import errno
import hashlib
import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from app.main_token_usage import backfill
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


def test_mixed_history_restart_and_rollback(store, monkeypatch):
    write(store, "legacy", None)
    write(store, "one\n🦜")
    write(store, "two", phase="executor_stderr")
    file = transcripts.path(store.db_path, RUN)
    assert file.parent.parent == Path(store.db_path).parent
    assert file.stat().st_mode & 0o777 == 0o600
    assert file.parent.stat().st_mode & 0o777 == 0o700
    assert [json.loads(line)["content"] for line in file.read_bytes().splitlines()] == [
        "one\n🦜",
        "two",
    ]
    with sqlite3.connect(store.db_path) as db:
        assert all(
            "content" not in json.loads(row[0])
            for row in db.execute(
                "SELECT detail_json FROM worker_activity_events WHERE run_id IS NOT NULL"
            )
        )
    monkeypatch.setenv("CHATTING_INLINE_TRANSCRIPTS", "1")
    store = SQLiteStateStore(store.db_path)
    write(store, "inline")
    assert history(store) == ["legacy", "one\n🦜", "two", "inline"]
    assert history(store, 2) == ["two", "inline"]
    assert [
        e["detail"]["content"]
        for e in store.list_recent_worker_activity(limit=10, include_internal=True)
    ] == history(store)[::-1]


def test_torn_tail_and_unpublished_lines(store):
    write(store, "first")
    file = transcripts.path(store.db_path, RUN)
    with file.open("ab") as out:
        out.write(b'{"content":"unpublished"}\n{"content":"' + b"x" * 9000)
    write(SQLiteStateStore(store.db_path), "second")
    assert history(store) == ["first", "second"]
    assert len([json.loads(line) for line in file.read_bytes().splitlines()]) == 3


def test_io_failure_is_visible_and_falls_back_inline(store, monkeypatch, caplog):
    def full(*args):
        raise OSError(errno.ENOSPC, "disk full")

    write(store, "first")
    monkeypatch.setattr(transcripts, "append", full)
    write(store, "saved")
    assert "disk full" in caplog.text
    transcripts.path(store.db_path, RUN).unlink()
    assert history(store) == ["[transcript unavailable]\n", "saved"]


def test_readers_only_see_committed_chunks(store):
    write(store, "0")
    with ThreadPoolExecutor() as pool:
        future = pool.submit(lambda: [write(store, str(i)) for i in range(1, 30)])
        for _ in range(30):
            snapshot = history(store)
            assert snapshot == [str(i) for i in range(len(snapshot))]
        future.result()
    assert len(history(store)) == 30


def test_token_replay_reads_file(store):
    write(
        store,
        json.dumps(
            {
                "method": "thread/tokenUsage/updated",
                "params": {
                    "threadId": "t",
                    "turnId": "turn",
                    "tokenUsage": {
                        "last": {"inputTokens": 2, "outputTokens": 1},
                        "total": {"inputTokens": 2},
                    },
                },
            }
        ),
    )
    with sqlite3.connect(store.db_path) as db:
        db.row_factory = sqlite3.Row
        assert db.execute("DELETE FROM model_token_usage").rowcount == 1
        db.commit()
        assert backfill(db, since="2000") == 1
        assert db.execute("SELECT run_id FROM model_token_usage").fetchone()[0] == RUN


def test_only_expire_completed_files_after_last_reference(store):
    write(store, "active")
    write(store, "finished", "done")
    write(store, "done", "done", "task_finished")
    write(store, "recent", "recent")
    write(store, "done", "recent", "task_finished", OLD + timedelta(days=19))
    with sqlite3.connect(store.db_path) as db:

        def prune():
            return prune_worker_diagnostics(
                db, retention_days=14, now=OLD + timedelta(days=20), batch_size=1
            )

        db.execute("""INSERT INTO worker_inbox
           (task_id,conversation_id,task_payload_json,state,staged_at,updated_at)
           VALUES ('task','c','{}','active','2024-01-01','2024-01-01')""")
        db.commit()
        assert prune()["worker_activity_events"] == 0
        db.execute("DELETE FROM worker_inbox")
        db.commit()
        assert prune()["transcript_files"] == 1
    assert not transcripts.path(store.db_path, "done").exists()
    assert history(store) == ["active", "recent", "done"]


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
