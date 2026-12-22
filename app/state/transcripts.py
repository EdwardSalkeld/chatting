"""Private, append-only executor output. SQLite publishes committed byte ranges."""

from __future__ import annotations

import fcntl
import hashlib
import json
import logging
import os
import sqlite3
from pathlib import Path

LOGGER = logging.getLogger(__name__)
OUTPUT = ("executor_stdout", "executor_stderr")


def database_path(connection: sqlite3.Connection) -> str:
    return connection.execute("PRAGMA database_list").fetchone()[2]


def path(db: str, run_id: str) -> Path:
    name = hashlib.sha256(run_id.encode()).hexdigest()
    return Path(f"{Path(db).resolve()}.transcripts") / f"{name}.jsonl"


def _sync_directory(directory: Path) -> None:
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def append(file: Path, payload: str) -> str:
    if not file.parent.exists():
        file.parent.mkdir(mode=0o700, exist_ok=True)
        _sync_directory(file.parent.parent)
    if file.parent.is_symlink():
        raise OSError("refusing symlinked transcript directory")
    data = payload.encode() + b"\n"
    fd = os.open(file, os.O_RDWR | os.O_CREAT | os.O_APPEND | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "a+b", buffering=0) as stream:
        fcntl.flock(fd, fcntl.LOCK_EX)
        end = stream.seek(0, os.SEEK_END)
        # Only a torn final line can be discarded. A complete but uncommitted
        # line is invisible because readers use exact ranges from SQLite.
        offset = end
        while offset and os.pread(fd, 1, offset - 1) != b"\n":
            start = max(0, offset - 8192)
            block = os.pread(fd, offset - start, start)
            newline = block.rfind(b"\n")
            if newline >= 0:
                offset = start + newline + 1
                break
            offset = start
        if offset != end:
            stream.truncate(offset)
        if stream.write(data) != len(data):
            raise OSError("short transcript write")
        os.fsync(fd)
        if end == 0:
            _sync_directory(file.parent)
    return json.dumps(
        {"transcript": [offset, len(data), hashlib.sha256(data).hexdigest()]}
    )


def read(db: str, row: sqlite3.Row) -> dict:
    detail = json.loads(row["detail_json"])
    if (
        row["phase"] not in OUTPUT
        or not isinstance(detail, dict)
        or "transcript" not in detail
    ):
        return detail
    file = path(db, row["run_id"])
    try:
        offset, size, checksum = detail["transcript"]
        if file.parent.is_symlink():
            raise OSError("refusing symlinked transcript directory")
        with os.fdopen(os.open(file, os.O_RDONLY | os.O_NOFOLLOW), "rb") as stream:
            stream.seek(offset)
            data = stream.read(size)
        if len(data) != size or not data.endswith(b"\n"):
            raise ValueError("incomplete transcript")
        if hashlib.sha256(data).hexdigest() != checksum:
            raise ValueError("transcript checksum mismatch")
        return json.loads(data)
    except (OSError, ValueError) as exc:
        LOGGER.error(
            "Transcript unavailable %s at activity %s: %s",
            file,
            row["activity_id"],
            exc,
        )
        return {
            "stream": row["phase"].removeprefix("executor_"),
            "content": "[transcript unavailable]\n",
        }


def expire(connection: sqlite3.Connection, cutoff: str) -> int:
    # The worker never appends after completion. Keep the inventory entry
    # until unlink succeeds, so an interruption is safe to retry.
    db = database_path(connection)
    rows = connection.execute(
        """
        SELECT f.run_id FROM transcript_files f
        LEFT JOIN worker_inbox i ON i.task_id=f.task_id
        WHERE (i.state IS NULL OR i.state='completed')
          AND julianday(COALESCE(f.finished_at,i.updated_at)) < julianday(?)
          AND NOT EXISTS (SELECT 1 FROM worker_activity_events e
                          WHERE e.task_id=f.task_id AND e.run_id=f.run_id)
    """,
        (cutoff,),
    ).fetchall()
    for (run_id,) in rows:
        file = path(db, run_id)
        if file.parent.is_symlink():
            raise OSError("refusing symlinked transcript directory")
        file.unlink(missing_ok=True)
        with connection:
            connection.execute("DELETE FROM transcript_files WHERE run_id=?", (run_id,))
    return len(rows)
