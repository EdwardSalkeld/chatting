"""Private, append-only executor output. SQLite publishes committed byte ranges."""

from __future__ import annotations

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
