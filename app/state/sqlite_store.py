"""SQLite-backed state store for the worker inbox and run history."""

from __future__ import annotations

import os
import sqlite3
import time
import json
import uuid
from collections.abc import Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Literal, cast

from app.broker import EgressQueueMessage, TaskQueueMessage
from app.state import token_usage, transcripts, work_items
from app.timefmt import format_utc, parse_utc
from app.models import (
    AttachmentRef,
    AuditEvent,
    ReplyChannel,
    RunRecord,
    TaskEnvelope,
)


# Nightly maintenance and other writers can hold the lock for longer than
# SQLite's five-second default. Losing a finished task's result is worse than
# waiting for it.
_BUSY_TIMEOUT_SECONDS = 30
# Stops a task that always fails from blocking its conversation forever.
_MAX_INTERRUPTED_RETRIES = 3

# Managers, supervisors and the activity API use separate connections, so WAL
# keeps readers from blocking a supervisor's lease commit.
_SCHEMA = """
PRAGMA journal_mode=WAL;
CREATE TABLE IF NOT EXISTS run_records (
    run_id TEXT PRIMARY KEY,
    envelope_id TEXT NOT NULL,
    source TEXT NOT NULL,
    workflow TEXT NOT NULL,
    latency_ms INTEGER NOT NULL,
    result_status TEXT NOT NULL,
    created_at TEXT NOT NULL,
    schema_version TEXT NOT NULL,
    work_item_id TEXT
);
CREATE TABLE IF NOT EXISTS codex_quota_snapshot (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    snapshot_json TEXT NOT NULL,
    observed_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS codex_quota_gate (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    blocked_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS speculative_unused_week (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    observed_start REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS codex_quota_retries (
    task_id TEXT PRIMARY KEY,
    attempts INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS speculative_runs (
    id TEXT PRIMARY KEY,
    job TEXT NOT NULL,
    repo TEXT NOT NULL,
    tier TEXT NOT NULL,
    request_json TEXT NOT NULL,
    task_id TEXT UNIQUE,
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS speculative_control (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    enabled INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS audit_events (
    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    envelope_id TEXT NOT NULL,
    source TEXT NOT NULL,
    workflow TEXT NOT NULL,
    result_status TEXT NOT NULL,
    detail_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    schema_version TEXT NOT NULL,
    work_item_id TEXT
);
CREATE TABLE IF NOT EXISTS dead_letters (
    dead_letter_id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    envelope_json TEXT NOT NULL,
    reason_codes_json TEXT NOT NULL,
    last_error TEXT,
    attempt_count INTEGER NOT NULL,
    status TEXT NOT NULL,
    created_at TEXT NOT NULL,
    replayed_run_id TEXT,
    schema_version TEXT NOT NULL,
    work_item_id TEXT
);
CREATE TABLE IF NOT EXISTS invalid_broker_tasks (
    guid TEXT PRIMARY KEY,
    reason TEXT NOT NULL,
    content TEXT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS egress_outbox (
    event_id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL,
    sequence INTEGER NOT NULL,
    event_kind TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    publish_state TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    work_item_id TEXT
);
CREATE INDEX IF NOT EXISTS egress_outbox_pending_order
    ON egress_outbox (publish_state, task_id, sequence, created_at);
CREATE INDEX IF NOT EXISTS egress_outbox_unacked_task
    ON egress_outbox(task_id) WHERE publish_state!='acked';
CREATE TABLE IF NOT EXISTS transcript_files (
    run_id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL,
    finished_at TEXT
);
CREATE TABLE IF NOT EXISTS worker_activity_events (
    activity_id INTEGER PRIMARY KEY AUTOINCREMENT,
    occurred_at TEXT NOT NULL,
    task_id TEXT,
    envelope_id TEXT,
    run_id TEXT,
    source TEXT,
    workflow TEXT,
    phase TEXT NOT NULL,
    summary TEXT NOT NULL,
    detail_json TEXT NOT NULL,
    is_internal INTEGER NOT NULL DEFAULT 0,
    work_item_id TEXT
);
CREATE TABLE IF NOT EXISTS conversation_routes (
    route_type TEXT NOT NULL,
    route_key TEXT NOT NULL,
    conversation_id TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (route_type, route_key),
    UNIQUE (conversation_id)
);
CREATE TABLE IF NOT EXISTS conversation_executors (
    conversation_id TEXT PRIMARY KEY,
    backend TEXT NOT NULL CHECK (backend IN ('exec', 'app-server'))
);
CREATE TABLE IF NOT EXISTS worker_inbox (
    task_id TEXT PRIMARY KEY,
    conversation_id TEXT NOT NULL,
    task_payload_json TEXT NOT NULL,
    broker_guid TEXT,
    state TEXT NOT NULL,
    parent_task_id TEXT,
    staged_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    reply_delivered_at TEXT,
    work_item_id TEXT,
    lease_owner TEXT
);
CREATE TABLE IF NOT EXISTS task_deliveries (
    guid TEXT PRIMARY KEY, task_id TEXT NOT NULL, queue TEXT NOT NULL,
    receipt TEXT NOT NULL, expires REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS task_deliveries_task ON task_deliveries(task_id);
-- Rows without deliveries are local jobs or already acknowledged by older workers.
CREATE VIEW IF NOT EXISTS admitted_tasks AS
    SELECT * FROM worker_inbox AS w WHERE
    NOT EXISTS (SELECT 1 FROM task_deliveries WHERE task_id=w.task_id)
    OR EXISTS (SELECT 1 FROM task_deliveries WHERE task_id=w.task_id AND expires > ((julianday('now') - 2440587.5) * 86400));
CREATE TABLE IF NOT EXISTS pickup_guard (queue TEXT PRIMARY KEY, until_time REAL NOT NULL);
CREATE INDEX IF NOT EXISTS worker_inbox_conversation_state
    ON worker_inbox (conversation_id, state, staged_at);
CREATE INDEX IF NOT EXISTS worker_inbox_work_item_state
    ON worker_inbox (work_item_id, state, staged_at);
CREATE INDEX IF NOT EXISTS worker_inbox_state_staged
    ON worker_inbox (state, staged_at, task_id);
CREATE INDEX IF NOT EXISTS worker_inbox_parent_state
    ON worker_inbox (parent_task_id, state, staged_at, task_id);
CREATE TABLE IF NOT EXISTS worker_telegram_history (
    history_id INTEGER PRIMARY KEY AUTOINCREMENT,
    target TEXT NOT NULL,
    message_id INTEGER NOT NULL,
    reply_to_message_id INTEGER,
    role TEXT NOT NULL,
    sender TEXT,
    content TEXT,
    attachments_json TEXT NOT NULL,
    task_id TEXT,
    event_id TEXT,
    occurred_at TEXT NOT NULL,
    created_at TEXT NOT NULL,
    topic_id INTEGER,
    work_item_id TEXT,
    UNIQUE (target, message_id)
);
-- The UNIQUE constraint above already indexes (target, message_id).
DROP INDEX IF EXISTS worker_telegram_history_target_message;
CREATE INDEX IF NOT EXISTS worker_telegram_history_scope
    ON worker_telegram_history (target, topic_id, message_id);
CREATE INDEX IF NOT EXISTS run_records_work_item_created
    ON run_records (work_item_id, created_at DESC);
CREATE INDEX IF NOT EXISTS audit_events_run_id ON audit_events (run_id);
CREATE INDEX IF NOT EXISTS worker_activity_task_id
    ON worker_activity_events (task_id, activity_id);
"""


@dataclass(frozen=True)
class InboxTask:
    task_message: TaskQueueMessage
    conversation_id: str
    work_item_id: str | None
    state: str
    parent_task_id: str | None


@dataclass(frozen=True)
class TelegramHistoryTurn:
    target: str
    topic_id: int | None
    message_id: int
    reply_to_message_id: int | None
    role: Literal["user", "assistant"]
    sender: str | None
    content: str | None
    attachments: list[AttachmentRef]
    occurred_at: datetime
    task_id: str | None
    event_id: str | None


class PickupBusy(Exception):
    """No pickup guard acquired. Retry discovery on the next collector pass."""


class SQLiteStateStore:
    """Persist worker inbox, run records and activity in SQLite."""

    def __init__(self, db_path: str) -> None:
        self._db_path = db_path
        self._initialize()

    @property
    def db_path(self) -> str:
        return self._db_path

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self._db_path, timeout=_BUSY_TIMEOUT_SECONDS)
        connection.row_factory = sqlite3.Row
        return connection

    def quarantine_invalid_task(self, guid: str, reason: str, content: str) -> None:
        """Persist a poison message before acknowledging its broker lease."""
        with self._transaction() as connection:
            connection.execute(
                "INSERT OR IGNORE INTO invalid_broker_tasks (guid, reason, content, created_at) VALUES (?, ?, ?, ?)",
                (guid, reason, content, format_utc(datetime.now(timezone.utc))),
            )
            row = connection.execute(
                "SELECT reason, content FROM invalid_broker_tasks WHERE guid = ?",
                (guid,),
            ).fetchone()
            if row is None or (row["reason"], row["content"]) != (reason, content):
                raise ValueError("conflicting quarantined broker task")

    def record_codex_quota(self, snapshot: dict, observed_at: float) -> None:
        with self._transaction() as connection:
            written = connection.execute(
                "INSERT INTO codex_quota_snapshot VALUES (1, ?, ?) "
                "ON CONFLICT(id) DO UPDATE SET snapshot_json=excluded.snapshot_json, observed_at=excluded.observed_at WHERE excluded.observed_at >= observed_at",
                (json.dumps(snapshot), observed_at),
            )
            if not written.rowcount:
                return
            # A completely unused allowance may report a reset that moves
            # forward on every poll. Remember when we first saw it unused so
            # the pacing clock can advance even before the first model turn.
            windows = snapshot.get("windows")
            weekly = (
                [
                    w
                    for w in windows
                    if isinstance(w, dict) and w.get("duration_minutes") == 10080
                ]
                if isinstance(windows, list)
                else []
            )
            if len(weekly) == 1:
                used = weekly[0].get("used_percent")
                if not isinstance(used, bool) and isinstance(used, (int, float)):
                    if used == 0:
                        connection.execute(
                            "INSERT INTO speculative_unused_week VALUES (1, ?) "
                            "ON CONFLICT(id) DO UPDATE SET observed_start=excluded.observed_start "
                            "WHERE excluded.observed_start - observed_start >= 604800",
                            (observed_at,),
                        )
                    elif 0 < used <= 100:
                        connection.execute(
                            "DELETE FROM speculative_unused_week WHERE id=1"
                        )
            allowed = snapshot.get("ordinary_usage_allowed")
            if allowed is False:
                connection.execute(
                    "INSERT INTO codex_quota_gate VALUES (1, ?) ON CONFLICT(id) DO UPDATE SET blocked_at=max(blocked_at, excluded.blocked_at)",
                    (observed_at,),
                )
            elif allowed is True:
                connection.execute(
                    "DELETE FROM codex_quota_gate WHERE id=1 AND blocked_at < ?",
                    (observed_at,),
                )

    def set_speculative_enabled(self, enabled: bool) -> None:
        with self._transaction() as connection:
            connection.execute(
                "INSERT INTO speculative_control VALUES (1, ?) ON CONFLICT(id) DO UPDATE SET enabled=excluded.enabled",
                (int(enabled),),
            )

    def codex_quota_retry_count(self, task_id: str) -> int:
        with closing(self._connect()) as connection:
            row = connection.execute(
                "SELECT attempts FROM codex_quota_retries WHERE task_id=?", (task_id,)
            ).fetchone()
            return int(row[0]) if row else 0

    def codex_quota_blocked(self) -> bool:
        with closing(self._connect()) as connection:
            return (
                connection.execute(
                    "SELECT 1 FROM codex_quota_gate WHERE id=1"
                ).fetchone()
                is not None
            )

    def block_codex_quota(self) -> None:
        with self._transaction() as connection:
            connection.execute(
                "INSERT INTO codex_quota_gate VALUES (1, ?) ON CONFLICT(id) DO UPDATE SET blocked_at=excluded.blocked_at",
                (time.time(),),
            )

    def park_codex_quota_task(self, task_id: str) -> None:
        """Persist the gate and an uncertain interruption before releasing a lease."""
        with self._transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            connection.execute(
                "INSERT INTO codex_quota_gate VALUES (1, ?) ON CONFLICT(id) DO UPDATE SET blocked_at=excluded.blocked_at",
                (time.time(),),
            )
            connection.execute(
                "UPDATE worker_inbox SET state='quota_interrupted' WHERE task_id=? AND state IN ('active', 'closing')",
                (task_id,),
            )

    def release_codex_quota_task(self, task_id: str, *, safe_to_retry: bool) -> None:
        if not safe_to_retry:
            self.retry_interrupted_task(task_id)
            return
        now = format_utc(datetime.now(timezone.utc))
        with self._transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            connection.execute(
                "UPDATE worker_inbox SET state='pending', lease_owner=NULL, updated_at=? WHERE task_id=? AND state='quota_interrupted'",
                (now, task_id),
            )
            self._release_followups(connection, task_id, now)

    def retry_interrupted_task(self, task_id: str) -> None:
        """Run an interrupted task again without waiting for a person.

        The executor is told to check what the earlier attempt already did.
        """
        with self._transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            self._retry_interrupted(
                connection, task_id, format_utc(datetime.now(timezone.utc))
            )

    def _retry_interrupted(
        self, connection: sqlite3.Connection, task_id: str, now: str
    ) -> None:
        row = connection.execute(
            """SELECT task_payload_json, reply_delivered_at,
                      (SELECT attempts FROM codex_quota_retries AS r
                       WHERE r.task_id = w.task_id) AS attempts
               FROM worker_inbox AS w
               WHERE task_id = ? AND state IN ('active', 'closing', 'quota_interrupted')""",
            (task_id,),
        ).fetchone()
        if row is None:
            return
        if row["reply_delivered_at"] is not None:
            state = "closing"  # Already answered: only the bookkeeping is left.
        elif (row["attempts"] or 0) >= _MAX_INTERRUPTED_RETRIES:
            from app.worker.runtime import build_completion_egress_messages

            state = "completed"
            self._queue_completions(
                connection,
                build_completion_egress_messages(
                    task_message=TaskQueueMessage.from_dict(
                        json.loads(row["task_payload_json"])
                    ),
                    visible_error_body=(
                        "This task kept getting interrupted, so I have stopped "
                        "retrying it. Some of it may already be done."
                    ),
                ),
                now,
            )
        else:
            state = "pending"
            connection.execute(
                "INSERT INTO codex_quota_retries VALUES (?, 1) ON CONFLICT(task_id) DO UPDATE SET attempts=attempts+1",
                (task_id,),
            )
        connection.execute(
            "UPDATE worker_inbox SET state=?, lease_owner=NULL, updated_at=? WHERE task_id=?",
            (state, now, task_id),
        )
        self._release_followups(connection, task_id, now)

    @staticmethod
    def _release_followups(
        connection: sqlite3.Connection, task_id: str, now: str
    ) -> None:
        connection.execute(
            "UPDATE worker_inbox SET state='pending', parent_task_id=NULL, updated_at=? WHERE parent_task_id=? AND state='attached'",
            (now, task_id),
        )

    def resume_interrupted_quota_task(self, task_id: str) -> bool:
        """After operator review, explicitly resume one unleased interrupted task."""
        with self._transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            updated = connection.execute(
                "UPDATE worker_inbox SET state='pending', updated_at=? WHERE task_id=? AND state='quota_interrupted' AND lease_owner IS NULL",
                (format_utc(datetime.now(timezone.utc)), task_id),
            )
            if updated.rowcount:
                connection.execute(
                    "INSERT INTO codex_quota_retries VALUES (?, 1) ON CONFLICT(task_id) DO UPDATE SET attempts=attempts+1",
                    (task_id,),
                )
            return bool(updated.rowcount)

    def interrupted_quota_tasks(self) -> list[str]:
        with closing(self._connect()) as connection:
            return [
                row[0]
                for row in connection.execute(
                    "SELECT task_id FROM worker_inbox WHERE state='quota_interrupted' ORDER BY staged_at, task_id"
                )
            ]

    def quota_review_items(self) -> list[dict]:
        with closing(self._connect()) as connection:
            return [
                dict(row)
                for row in connection.execute(
                    "SELECT task_id, work_item_id, staged_at, lease_owner FROM worker_inbox WHERE state='quota_interrupted' ORDER BY staged_at, task_id"
                )
            ]

    def discard_interrupted_quota_task(self, task_id: str) -> bool:
        """Close an interrupted or still waiting task without running it."""
        now = format_utc(datetime.now(timezone.utc))
        with self._transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            updated = connection.execute(
                "UPDATE worker_inbox SET state='completed', updated_at=? WHERE task_id=? AND state IN ('quota_interrupted', 'pending') AND lease_owner IS NULL",
                (now, task_id),
            )
            if updated.rowcount:
                from app.worker.runtime import build_completion_egress_messages

                payload = connection.execute(
                    "SELECT task_payload_json FROM worker_inbox WHERE task_id=?",
                    (task_id,),
                ).fetchone()[0]
                self._queue_completions(
                    connection,
                    build_completion_egress_messages(
                        task_message=TaskQueueMessage.from_dict(json.loads(payload))
                    ),
                    now,
                )
                connection.execute(
                    "UPDATE worker_inbox SET state='pending', parent_task_id=NULL, updated_at=? WHERE parent_task_id=? AND state='attached'",
                    (now, task_id),
                )
            return bool(updated.rowcount)

    @contextmanager
    def _transaction(self) -> Iterator[sqlite3.Connection]:
        """Commit on success, roll back on error, and always close."""
        with closing(self._connect()) as connection, connection:
            yield connection

    def _initialize(self) -> None:
        Path(self._db_path).parent.mkdir(parents=True, exist_ok=True)
        with self._transaction() as connection:
            connection.executescript(_SCHEMA)
            work_items.initialize(connection)
            work_items.migrate_identity(connection)
            token_usage.initialize(connection)

    def work_item_slots(self) -> tuple[set[str], set[str], set[str]]:
        """Return running, waiting and review-blocked items in one snapshot."""
        running: set[str] = set()
        waiting: set[str] = set()
        blocked: set[str] = set()
        with closing(self._connect()) as db:
            for row in db.execute("""
                SELECT w.work_item_id, w.state,
                       json_extract(w.task_payload_json, '$.envelope.reply_channel.metadata.speculative_run') AS speculative,
                       json_extract(w.task_payload_json, '$.envelope.source') AS source,
                       EXISTS (SELECT 1 FROM admitted_tasks a WHERE a.task_id=w.task_id) AS admitted
                FROM worker_inbox w
                WHERE w.state IN ('pending','triage_pending','active','closing','quota_interrupted')
                  AND w.parent_task_id IS NULL
            """):
                item = row["work_item_id"]
                if row["state"] == "quota_interrupted":
                    blocked.add(item)
                elif row["state"] in ("active", "closing"):
                    # Running supervisors retain ownership past broker expiry.
                    running.add(item)
                elif (
                    row["admitted"]
                    and row["source"] != "internal"
                    and row["speculative"] is None
                ):
                    waiting.add(item)
        return running, waiting - blocked, blocked

    def begin_pickup(self, queue: str, limit: int, guard_seconds: float) -> bool:
        # A lost pickup reply may hide the head of the FIFO. Do not pass it
        # until its lease has expired, even across a manager restart.
        with self._transaction() as db:
            # This connection only reserves the queue. Let SQLite retry for
            # one poll interval, then yield the whole pass if still busy.
            db.execute("PRAGMA busy_timeout = 1000")
            try:
                db.execute("BEGIN IMMEDIATE")
            except sqlite3.OperationalError as exc:
                if getattr(exc, "sqlite_errorcode", 0) & 0xFF != sqlite3.SQLITE_BUSY:
                    raise
                raise PickupBusy(queue) from exc
            if db.execute(
                "SELECT 1 FROM pickup_guard WHERE queue=? AND until_time>?",
                (queue, time.time()),
            ).fetchone():
                return False
            if (
                db.execute(
                    """SELECT count(DISTINCT d.task_id) FROM task_deliveries d CROSS JOIN worker_inbox w USING(task_id)
                WHERE queue=? AND expires>? AND state IN ('pending','triage_pending')""",
                    (queue, time.time()),
                ).fetchone()[0]
                >= limit
            ):
                return False
            db.execute(
                "INSERT OR REPLACE INTO pickup_guard VALUES (?,?)",
                (queue, time.time() + guard_seconds),
            )
            return True

    def end_pickup(self, queue: str) -> None:
        with self._transaction() as db:
            db.execute("DELETE FROM pickup_guard WHERE queue=?", (queue,))

    def completed_deliveries(self) -> list[sqlite3.Row]:
        with closing(self._connect()) as db:
            return db.execute("""SELECT d.* FROM task_deliveries d CROSS JOIN worker_inbox w USING(task_id)
                WHERE w.state='completed'""").fetchall()

    def forget_delivery(self, guid: str, receipt: str) -> None:
        with self._transaction() as db:
            db.execute(
                "DELETE FROM task_deliveries WHERE guid=? AND receipt=?",
                (guid, receipt),
            )

    def stage_inbox_task(
        self,
        task_message: TaskQueueMessage,
        *,
        broker_guid: str | None = None,
        needs_triage: bool = False,
        delivery: tuple[str, str, float] | None = None,
    ) -> bool:
        """Register a live delivery or a locally generated task."""
        route_type, route_key = _conversation_route(task_message)
        now = format_utc(datetime.now(timezone.utc))
        with self._transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                """
                SELECT conversation_id FROM conversation_routes
                WHERE route_type = ? AND route_key = ?
                """,
                (route_type, route_key),
            ).fetchone()
            if task_message.work_item_id:
                # The handler owns identity. Transport is only an address; an
                # event returning to this item must resume its existing session.
                conversation_id = task_message.work_item_id
            elif row is None:
                conversation_id = f"conv_{uuid.uuid4().hex}"
                connection.execute(
                    """
                    INSERT INTO conversation_routes (
                        route_type, route_key, conversation_id, created_at
                    ) VALUES (?, ?, ?, ?)
                    """,
                    (route_type, route_key, conversation_id, now),
                )
            else:
                conversation_id = str(row["conversation_id"])
            cursor = connection.execute(
                """
                INSERT OR IGNORE INTO worker_inbox (
                    task_id, conversation_id, task_payload_json, broker_guid,
                    state, parent_task_id, staged_at, updated_at, reply_delivered_at
                ) VALUES (?, ?, ?, ?, ?, NULL, ?, ?, NULL)
                """,
                (
                    task_message.task_id,
                    conversation_id,
                    json.dumps(task_message.to_dict(), sort_keys=True),
                    broker_guid,
                    "triage_pending" if needs_triage else "pending",
                    now,
                    now,
                ),
            )
            if cursor.rowcount > 0:
                assignment = work_items.assign(
                    connection,
                    task=task_message,
                    conversation_id=conversation_id,
                    created_at=now,
                )
                connection.execute(
                    "UPDATE worker_inbox SET work_item_id = ? WHERE task_id = ?",
                    (assignment.work_item_id, task_message.task_id),
                )
            if delivery:
                queue, receipt, expires = delivery
                connection.execute(
                    "INSERT OR REPLACE INTO task_deliveries VALUES (?,?,?,?,?)",
                    (broker_guid, task_message.task_id, queue, receipt, expires),
                )
                connection.execute("DELETE FROM pickup_guard WHERE queue=?", (queue,))
            self._record_telegram_inbound(connection, task_message, created_at=now)
        return cursor.rowcount > 0

    def next_triage_task(self) -> TaskQueueMessage | None:
        """Return the oldest durable notification awaiting optional triage."""
        with closing(self._connect()) as connection:
            row = connection.execute(
                "SELECT task_payload_json FROM admitted_tasks WHERE state = 'triage_pending' AND NOT EXISTS (SELECT 1 FROM codex_quota_gate) ORDER BY staged_at, task_id LIMIT 1"
            ).fetchone()
        return TaskQueueMessage.from_dict(json.loads(row[0])) if row else None

    @staticmethod
    def _queue_completions(
        connection: sqlite3.Connection, completions: list[EgressQueueMessage], now: str
    ) -> None:
        for message in completions:
            connection.execute(
                """INSERT OR IGNORE INTO egress_outbox
                (event_id, task_id, sequence, event_kind, payload_json, publish_state, created_at, updated_at, work_item_id)
                VALUES (?, ?, ?, ?, ?, 'pending_publish', ?, ?, (SELECT work_item_id FROM work_item_events WHERE task_id = ?))""",
                (
                    message.event_id,
                    message.task_id,
                    message.sequence,
                    message.event_kind,
                    json.dumps(message.to_dict(), sort_keys=True),
                    now,
                    now,
                    message.task_id,
                ),
            )

    def resolve_triage(
        self,
        task_message: TaskQueueMessage,
        *,
        forward: bool,
        completions: list[EgressQueueMessage],
    ) -> bool:
        """Atomically release a notification or queue its suppressed completion."""
        if not forward and not completions:
            raise ValueError("suppressed triage requires a completion event")
        now = format_utc(datetime.now(timezone.utc))
        with self._transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT state FROM worker_inbox WHERE task_id = ?",
                (task_message.task_id,),
            ).fetchone()
            if row is None or row["state"] != "triage_pending":
                return False
            if not forward:
                self._queue_completions(connection, completions, now)
            connection.execute(
                "UPDATE worker_inbox SET state = ?, updated_at = ? WHERE task_id = ? AND state = 'triage_pending'",
                ("pending" if forward else "completed", now, task_message.task_id),
            )
            return True

    def get_work_assignment(self, *, task_id: str) -> work_items.WorkAssignment | None:
        with closing(self._connect()) as connection:
            row = connection.execute(
                "SELECT work_item_id, route_reason FROM work_item_events WHERE task_id = ?",
                (task_id,),
            ).fetchone()
            if row is None:
                return None
            return work_items.WorkAssignment(
                str(row["work_item_id"]), str(row["route_reason"])
            )

    def get_work_model_tier(self, *, work_item_id: str) -> str:
        with closing(self._connect()) as connection:
            row = connection.execute(
                "SELECT model_tier FROM work_items WHERE work_item_id = ?",
                (work_item_id,),
            ).fetchone()
        if row is None:
            raise KeyError(work_item_id)
        return str(row["model_tier"])

    def set_work_model_tier(self, *, work_item_id: str, tier: str) -> None:
        if tier not in ("high", "low", "auto"):
            raise ValueError("model tier must be high, low, or auto")
        with self._transaction() as connection:
            cursor = connection.execute(
                "UPDATE work_items SET model_tier = ? WHERE work_item_id = ?",
                (tier, work_item_id),
            )
            if cursor.rowcount != 1:
                raise KeyError(work_item_id)

    def get_conversation_executor(self, *, conversation_id: str) -> str:
        with closing(self._connect()) as connection:
            row = connection.execute(
                "SELECT backend FROM conversation_executors WHERE conversation_id = ?",
                (conversation_id,),
            ).fetchone()
        return str(row["backend"]) if row else "exec"

    def set_conversation_executor(self, *, conversation_id: str, backend: str) -> None:
        if backend not in ("exec", "app-server"):
            raise ValueError("executor must be exec or app-server")
        with self._transaction() as connection:
            if (
                connection.execute(
                    "SELECT 1 FROM conversation_routes WHERE conversation_id = ? "
                    "UNION ALL SELECT 1 FROM work_items WHERE work_item_id = ?",
                    (conversation_id, conversation_id),
                ).fetchone()
                is None
            ):
                raise KeyError(conversation_id)
            connection.execute(
                "INSERT INTO conversation_executors (conversation_id, backend) VALUES (?, ?) "
                "ON CONFLICT(conversation_id) DO UPDATE SET backend = excluded.backend",
                (conversation_id, backend),
            )

    def legacy_work_sessions(self, *, work_item_id: str) -> list[str]:
        """Keep all old associations so migration cannot hide competing threads."""
        with self._transaction() as connection:
            rows = connection.execute(
                "SELECT origin_conversation_id FROM work_items WHERE work_item_id = ? "
                "UNION SELECT legacy_id FROM work_item_session_aliases WHERE work_item_id = ?",
                (work_item_id, work_item_id),
            ).fetchall()
        return [str(row[0]) for row in rows if str(row[0]).startswith("conv_")]

    def get_work_explicit_finish(self, *, work_item_id: str) -> bool:
        with closing(self._connect()) as connection:
            row = connection.execute(
                "SELECT explicit_finish FROM work_items WHERE work_item_id = ?",
                (work_item_id,),
            ).fetchone()
        if row is None:
            raise KeyError(work_item_id)
        return bool(row["explicit_finish"])

    def set_work_explicit_finish(self, *, work_item_id: str, enabled: bool) -> None:
        if not isinstance(enabled, bool):
            raise ValueError("explicit_finish must be a boolean")
        with self._transaction() as connection:
            cursor = connection.execute(
                "UPDATE work_items SET explicit_finish = ? WHERE work_item_id = ?",
                (int(enabled), work_item_id),
            )
            if cursor.rowcount != 1:
                raise KeyError(work_item_id)

    def work_origin_channel(self, *, work_item_id: str) -> ReplyChannel:
        """Return the recorded origin for context; it does not select a reply."""
        with closing(self._connect()) as connection:
            row = connection.execute(
                "SELECT preferred_reply_json FROM work_items WHERE work_item_id = ?",
                (work_item_id,),
            ).fetchone()
        if row is None:
            raise KeyError(work_item_id)
        value = json.loads(row["preferred_reply_json"])
        return ReplyChannel(
            type=value["type"],
            target=value["target"],
            metadata=value.get("metadata", {}),
        )

    def _record_telegram_inbound(
        self,
        connection: sqlite3.Connection,
        task_message: TaskQueueMessage,
        *,
        created_at: str,
    ) -> None:
        envelope = task_message.envelope
        if envelope.reply_channel.type != "telegram":
            return
        metadata = envelope.reply_channel.metadata
        message_id = _positive_metadata_int(metadata, "message_id")
        if message_id is None:
            return
        content = envelope.content.strip()
        sender = metadata.get("sender")
        if not isinstance(sender, str) or not sender.strip():
            sender = envelope.actor
        connection.execute(
            """
            INSERT OR IGNORE INTO worker_telegram_history (
                target, topic_id, message_id, reply_to_message_id, role, sender,
                content, attachments_json, task_id, event_id,
                occurred_at, created_at, work_item_id
            ) VALUES (?, ?, ?, ?, 'user', ?, ?, ?, ?, NULL, ?, ?,
                (SELECT work_item_id FROM work_item_events WHERE task_id = ?))
            """,
            (
                envelope.reply_channel.target,
                _positive_metadata_int(metadata, "message_thread_id"),
                message_id,
                _positive_metadata_int(metadata, "reply_to_message_id"),
                sender.strip() if isinstance(sender, str) and sender.strip() else None,
                content or None,
                _serialize_attachments(envelope.attachments),
                task_message.task_id,
                format_utc(envelope.received_at),
                created_at,
                task_message.task_id,
            ),
        )

    def record_telegram_outbound(
        self,
        *,
        target: str,
        message_id: int,
        content: str | None,
        attachment: AttachmentRef | None,
        task_id: str,
        event_id: str,
        occurred_at: datetime,
        topic_id: int | None = None,
    ) -> None:
        if topic_id is not None and (type(topic_id) is not int or topic_id <= 0):
            raise ValueError("topic_id must be a positive integer")
        if not target.strip():
            raise ValueError("target is required")
        if message_id <= 0:
            raise ValueError("message_id must be positive")
        if not task_id.strip():
            raise ValueError("task_id is required")
        if not event_id.strip():
            raise ValueError("event_id is required")
        if occurred_at.tzinfo is None:
            raise ValueError("occurred_at must be timezone-aware")
        attachments = [] if attachment is None else [attachment]
        normalized_content = content.strip() if content is not None else ""
        if not normalized_content and not attachments:
            raise ValueError("content or attachment is required")
        now = format_utc(datetime.now(timezone.utc))
        with self._transaction() as connection:
            connection.execute(
                """
                INSERT OR IGNORE INTO worker_telegram_history (
                    target, topic_id, message_id, reply_to_message_id, role, sender,
                    content, attachments_json, task_id, event_id,
                    occurred_at, created_at, work_item_id
                ) VALUES (?, ?,
                    ?, NULL, 'assistant', NULL, ?, ?, ?, ?, ?, ?,
                    (SELECT work_item_id FROM work_item_events WHERE task_id = ?))
                """,
                (
                    target,
                    topic_id,
                    message_id,
                    normalized_content or None,
                    _serialize_attachments(attachments),
                    task_id,
                    event_id,
                    format_utc(occurred_at),
                    now,
                    task_id,
                ),
            )

    def list_telegram_history_around(
        self,
        *,
        target: str,
        topic_id: int | None = None,
        message_id: int,
        before: int = 12,
        after: int = 12,
    ) -> list[TelegramHistoryTurn]:
        if not target.strip():
            raise ValueError("target is required")
        if message_id <= 0:
            raise ValueError("message_id must be positive")
        if before < 0 or after < 0:
            raise ValueError("before and after must be non-negative")
        with closing(self._connect()) as connection:
            anchor = connection.execute(
                """
                SELECT message_id FROM worker_telegram_history
                WHERE target = ? AND topic_id IS ? AND message_id = ?
                """,
                (target, topic_id, message_id),
            ).fetchone()
            if anchor is None:
                return []
            earlier = connection.execute(
                """
                SELECT * FROM worker_telegram_history
                WHERE target = ? AND topic_id IS ? AND message_id <= ?
                ORDER BY message_id DESC LIMIT ?
                """,
                (target, topic_id, message_id, before + 1),
            ).fetchall()
            later = connection.execute(
                """
                SELECT * FROM worker_telegram_history
                WHERE target = ? AND topic_id IS ? AND message_id > ?
                ORDER BY message_id ASC LIMIT ?
                """,
                (target, topic_id, message_id, after),
            ).fetchall()
        rows = list(reversed(earlier)) + list(later)
        return [_telegram_history_turn_from_row(row) for row in rows]

    def list_recent_telegram_history(
        self,
        *,
        target: str,
        topic_id: int | None = None,
        before_message_id: int,
        limit: int = 30,
    ) -> list[TelegramHistoryTurn]:
        if not target.strip() or before_message_id <= 0 or not 1 <= limit <= 100:
            raise ValueError("invalid recent history request")
        with closing(self._connect()) as connection:
            rows = connection.execute(
                """SELECT * FROM worker_telegram_history
                WHERE target = ? AND topic_id IS ? AND message_id < ?
                ORDER BY message_id DESC LIMIT ?""",
                (target, topic_id, before_message_id, limit),
            ).fetchall()
        return [_telegram_history_turn_from_row(row) for row in reversed(rows)]

    def search_telegram_history(
        self,
        *,
        target: str,
        topic_id: int | None = None,
        query: str,
        sender: str | None = None,
        since: datetime | None = None,
        until: datetime | None = None,
        limit: int = 20,
    ) -> list[TelegramHistoryTurn]:
        words = query.split()
        if not target.strip() or not words or not 1 <= limit <= 50:
            raise ValueError("target, query, and limit (1-50) are required")
        clauses = ["target = ?", "topic_id IS ?"]
        params: list[object] = [target, topic_id]
        for word in words:
            clauses.append("content LIKE ? ESCAPE '\\'")
            params.append(
                "%"
                + word.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
                + "%"
            )
        if sender:
            clauses.append("sender LIKE ? ESCAPE '\\'")
            params.append(
                "%"
                + sender.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
                + "%"
            )
        for boundary, operator in ((since, ">="), (until, "<=")):
            if boundary is not None:
                if boundary.tzinfo is None:
                    raise ValueError("date filters must include a timezone")
                clauses.append(f"occurred_at {operator} ?")
                params.append(format_utc(boundary))
        params.append(limit)
        with closing(self._connect()) as connection:
            rows = connection.execute(
                "SELECT * FROM worker_telegram_history WHERE "
                + " AND ".join(clauses)
                + " ORDER BY message_id DESC LIMIT ?",
                params,
            ).fetchall()
        return [_telegram_history_turn_from_row(row) for row in rows]

    def claim_next_inbox_task(self) -> InboxTask | None:
        """Atomically lease the oldest runnable task, one per work item."""
        from app.worker.speculative_quota import eligible_quota

        with self._transaction() as connection:
            # A negative result can wait for the next tick. Always select the
            # actual winner under the write lock, even if another slot raced us.
            candidate = connection.execute(
                """SELECT 1 FROM admitted_tasks
                   WHERE state IN ('pending', 'closing') AND lease_owner IS NULL
                     AND (state = 'pending' OR parent_task_id IS NULL)
                   LIMIT 1"""
            ).fetchone()
            if candidate is None:
                return None
            # Supervisors claim while answering the manager, which waits only ten
            # seconds, and an unclaimed task is simply retried on the next tick.
            connection.execute("PRAGMA busy_timeout = 5000")
            connection.execute("BEGIN IMMEDIATE")
            blocked = (
                connection.execute(
                    "SELECT 1 FROM codex_quota_gate WHERE id=1"
                ).fetchone()
                is not None
            )
            speculative_allowed = eligible_quota(connection, time.time()) is not None
            row = connection.execute(
                """
                SELECT candidate.* FROM admitted_tasks AS candidate
                WHERE candidate.lease_owner IS NULL
                  AND (? = 0 OR candidate.state = 'closing' OR
                       (json_extract(candidate.task_payload_json, '$.envelope.source') = 'internal'
                        AND json_extract(candidate.task_payload_json, '$.envelope.reply_channel.type') = 'internal'
                        AND json_extract(candidate.task_payload_json, '$.envelope.reply_channel.target') = 'heartbeat'))
                  AND (json_extract(candidate.task_payload_json, '$.envelope.reply_channel.metadata.speculative_run') IS NULL
                       OR (candidate.state = 'closing'
                           OR (? AND EXISTS (SELECT 1 FROM speculative_control WHERE id=1 AND enabled=1) AND EXISTS (SELECT 1 FROM speculative_runs AS spec WHERE spec.task_id = candidate.task_id)
                               AND NOT EXISTS (SELECT 1 FROM worker_inbox AS active JOIN speculative_runs AS spec ON spec.task_id = active.task_id WHERE active.lease_owner IS NOT NULL))))
                  AND (candidate.state = 'pending'
                       OR (candidate.state = 'closing' AND candidate.parent_task_id IS NULL))
                  AND NOT EXISTS (
                      SELECT 1 FROM worker_inbox AS owned
                      WHERE (owned.work_item_id = candidate.work_item_id
                             OR (owned.conversation_id = candidate.conversation_id
                                 AND EXISTS (SELECT 1 FROM conversation_executors AS mode
                                             WHERE mode.conversation_id = candidate.conversation_id
                                               AND mode.backend = 'app-server')))
                        AND owned.lease_owner IS NOT NULL
                  )
                  AND NOT EXISTS (
                      SELECT 1 FROM worker_inbox AS earlier
                      WHERE (earlier.work_item_id = candidate.work_item_id
                             OR (earlier.conversation_id = candidate.conversation_id
                                 AND EXISTS (SELECT 1 FROM conversation_executors AS mode
                                             WHERE mode.conversation_id = candidate.conversation_id
                                               AND mode.backend = 'app-server')))
                        AND earlier.parent_task_id IS NULL
                        AND earlier.state IN ('triage_pending', 'pending', 'active', 'closing', 'quota_interrupted')
                        AND (earlier.staged_at < candidate.staged_at
                             OR (earlier.staged_at = candidate.staged_at
                                 AND earlier.task_id < candidate.task_id))
                  )
                ORDER BY CASE candidate.state WHEN 'closing' THEN 0 ELSE 1 END,
                         CASE WHEN json_extract(candidate.task_payload_json, '$.envelope.reply_channel.metadata.speculative_run') IS NULL THEN 0 ELSE 1 END,
                         candidate.staged_at ASC, candidate.task_id ASC
                LIMIT 1
                """,
                (int(blocked), int(speculative_allowed)),
            ).fetchone()
            if row is None:
                return None
            now = format_utc(datetime.now(timezone.utc))
            lease_owner = uuid.uuid4().hex
            claimed_state = str(row["state"])
            connection.execute(
                """
                UPDATE worker_inbox SET state = ?, lease_owner = ?, updated_at = ?
                WHERE task_id = ? AND lease_owner IS NULL
                """,
                (
                    "active" if claimed_state == "pending" else "closing",
                    lease_owner,
                    now,
                    row["task_id"],
                ),
            )
        return _inbox_task_from_row(
            row, state="active" if claimed_state == "pending" else claimed_state
        )

    def inbox_queue_summary(self) -> dict[str, object]:
        """Return durable queued and running counts for the activity view."""
        with closing(self._connect()) as connection:
            rows = connection.execute(
                """
                SELECT state, lease_owner, COUNT(*) AS count,
                       MIN(staged_at) AS oldest FROM worker_inbox
                WHERE state IN ('triage_pending', 'pending', 'active', 'closing', 'quota_interrupted')
                  AND parent_task_id IS NULL
                GROUP BY state, lease_owner IS NOT NULL
                """
            ).fetchall()
        waiting = [row for row in rows if row["lease_owner"] is None]
        queued = sum(int(row["count"]) for row in waiting)
        running = sum(
            int(row["count"]) for row in rows if row["lease_owner"] is not None
        )
        return {
            "queued": queued,
            "running": running,
            "oldest_queued_at": min((row["oldest"] for row in waiting), default=None),
        }

    def recover_inbox_tasks(self, *, supervised_task_ids: tuple[str, ...] = ()) -> None:
        """Recover abandoned leases, leaving live supervisors and their bundles alone."""
        now = format_utc(datetime.now(timezone.utc))
        with self._transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            connection.execute(
                "CREATE TEMP TABLE supervised_tasks (task_id TEXT PRIMARY KEY)"
            )
            connection.executemany(
                "INSERT INTO supervised_tasks (task_id) VALUES (?)",
                [(task_id,) for task_id in supervised_task_ids],
            )
            connection.execute(
                "UPDATE worker_inbox SET lease_owner = NULL WHERE lease_owner IS NOT NULL "
                "AND task_id NOT IN (SELECT task_id FROM supervised_tasks)"
            )
            for row in connection.execute(
                """
                SELECT task_id FROM worker_inbox
                WHERE state IN ('active', 'quota_interrupted')
                  AND task_id NOT IN (SELECT task_id FROM supervised_tasks)
                """
            ).fetchall():
                self._retry_interrupted(connection, row["task_id"], now)
            connection.execute(
                """
                UPDATE worker_inbox
                SET state = 'pending', parent_task_id = NULL, updated_at = ?
                WHERE state = 'attached'
                  AND parent_task_id NOT IN (SELECT task_id FROM supervised_tasks)
                """,
                (now,),
            )

    def claim_conversation_followups(self, *, parent_task_id: str) -> list[InboxTask]:
        """Attach all currently pending Telegram turns in the parent's conversation."""
        from app.model_command import parse_model_command
        from app.usage_command import is_usage_command_envelope

        if not parent_task_id:
            raise ValueError("parent_task_id is required")
        now = format_utc(datetime.now(timezone.utc))
        with self._transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            parent = connection.execute(
                "SELECT conversation_id, state, parent_task_id FROM worker_inbox WHERE task_id = ?",
                (parent_task_id,),
            ).fetchone()
            if parent is None or parent["state"] not in {"active", "attached"}:
                return []
            if parent["state"] == "attached":
                # Follow-ups always belong to the running root, even when the
                # reply that discovers them is scoped to an attached child.
                root = connection.execute(
                    "SELECT state FROM worker_inbox WHERE task_id = ?",
                    (parent["parent_task_id"],),
                ).fetchone()
                if root is None or root["state"] != "active":
                    return []
                parent_task_id = parent["parent_task_id"]
            rows = connection.execute(
                """
                SELECT w.*, EXISTS (SELECT 1 FROM admitted_tasks a WHERE a.task_id=w.task_id) AS admitted
                FROM worker_inbox w
                WHERE NOT EXISTS (SELECT 1 FROM codex_quota_gate)
                  AND conversation_id = ? AND state IN ('pending','triage_pending') AND task_id != ?
                ORDER BY staged_at ASC, task_id ASC
                """,
                (parent["conversation_id"], parent_task_id),
            ).fetchall()
            attached: list[InboxTask] = []
            for row in rows:
                # Never attach a later turn ahead of a lease awaiting redelivery.
                if not row["admitted"] or row["state"] == "triage_pending":
                    break
                message = TaskQueueMessage.from_dict(
                    json.loads(row["task_payload_json"])
                )
                if message.envelope.reply_channel.type != "telegram":
                    continue
                if parse_model_command(message.envelope) or is_usage_command_envelope(
                    message.envelope
                ):
                    # Process commands in order as separate deterministic tasks.
                    break
                connection.execute(
                    """
                    UPDATE worker_inbox
                    SET state = 'attached', parent_task_id = ?, updated_at = ?
                    WHERE task_id = ? AND state = 'pending'
                    """,
                    (parent_task_id, now, row["task_id"]),
                )
                attached.append(
                    _inbox_task_from_row(
                        row, state="attached", parent_task_id=parent_task_id
                    )
                )
        return attached

    def has_unresolved_attached_followups(self, *, parent_task_id: str) -> bool:
        with closing(self._connect()) as connection:
            row = connection.execute(
                """
                SELECT 1 FROM worker_inbox
                WHERE parent_task_id = ? AND state = 'attached'
                LIMIT 1
                """,
                (parent_task_id,),
            ).fetchone()
        return row is not None

    def mark_inbox_reply_delivered(self, *, parent_task_id: str) -> bool:
        """Record delivery, closing the resolved conversation bundle.

        An early pickup reaction or progress message must not stop later calls
        from peeking at the conversation. With no attached turns the parent
        therefore stays active until normal executor completion; the timestamp
        still lets restart recovery avoid rerunning already-visible work.

        A task that is still pending is different: no worker owns it, so a
        successful task-scoped reply cannot be an executor progress update.
        This can happen when a direct reply succeeds but the launching process
        exits before it claims the staged row. Close that row immediately so a
        later worker restart records its completion instead of replaying it.
        """
        now = format_utc(datetime.now(timezone.utc))
        with self._transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            cursor = connection.execute(
                """
                UPDATE worker_inbox
                SET reply_delivered_at = ?, updated_at = ?
                WHERE task_id = ? AND state IN ('triage_pending', 'pending', 'active', 'attached')
                """,
                (now, now, parent_task_id),
            )
            if cursor.rowcount:
                replied_task = connection.execute(
                    "SELECT state, parent_task_id FROM worker_inbox WHERE task_id = ?",
                    (parent_task_id,),
                ).fetchone()
                bundle_parent_task_id = (
                    replied_task["parent_task_id"]
                    if replied_task is not None and replied_task["parent_task_id"]
                    else parent_task_id
                )
                attached = connection.execute(
                    """
                    SELECT 1 FROM worker_inbox
                    WHERE parent_task_id = ? AND state = 'attached' LIMIT 1
                    """,
                    (bundle_parent_task_id,),
                ).fetchone()
                if replied_task is not None and replied_task["state"] in {
                    "triage_pending",
                    "pending",
                }:
                    connection.execute(
                        """
                        UPDATE worker_inbox SET state = 'closing', updated_at = ?
                        WHERE task_id = ? AND state IN ('triage_pending', 'pending')
                        """,
                        (now, parent_task_id),
                    )
                elif attached is not None or bundle_parent_task_id != parent_task_id:
                    connection.execute(
                        """
                        UPDATE worker_inbox
                        SET state = 'closing', reply_delivered_at = ?, updated_at = ?
                        WHERE task_id = ? AND state IN ('active', 'attached')
                        """,
                        (now, now, bundle_parent_task_id),
                    )
                    connection.execute(
                        """
                        UPDATE worker_inbox
                        SET state = 'closing', reply_delivered_at = ?, updated_at = ?
                        WHERE parent_task_id = ? AND state = 'attached'
                        """,
                        (now, now, bundle_parent_task_id),
                    )
        return cursor.rowcount > 0

    def finish_inbox_task(self, *, parent_task_id: str) -> list[InboxTask]:
        """Complete a delivered bundle, or release unresolved children separately."""
        now = format_utc(datetime.now(timezone.utc))
        with self._transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            parent = connection.execute(
                "SELECT state FROM worker_inbox WHERE task_id = ?",
                (parent_task_id,),
            ).fetchone()
            if parent is None:
                return []
            children = connection.execute(
                """
                SELECT * FROM worker_inbox
                WHERE parent_task_id = ? AND state IN ('attached', 'closing')
                ORDER BY staged_at ASC, task_id ASC
                """,
                (parent_task_id,),
            ).fetchall()
            delivered = parent["state"] == "closing"
            if delivered:
                connection.execute(
                    """
                    UPDATE worker_inbox SET state = 'completed', lease_owner = NULL, updated_at = ?
                    WHERE task_id = ? OR parent_task_id = ?
                    """,
                    (now, parent_task_id, parent_task_id),
                )
            else:
                connection.execute(
                    """
                    UPDATE worker_inbox SET state = 'completed', lease_owner = NULL, updated_at = ?
                    WHERE task_id = ?
                    """,
                    (now, parent_task_id),
                )
                connection.execute(
                    """
                    UPDATE worker_inbox
                    SET state = 'pending', parent_task_id = NULL, updated_at = ?
                    WHERE parent_task_id = ? AND state = 'attached'
                    """,
                    (now, parent_task_id),
                )
        if not delivered:
            return []
        return [_inbox_task_from_row(row, state="completed") for row in children]

    def list_closing_inbox_followups(self, *, parent_task_id: str) -> list[InboxTask]:
        with closing(self._connect()) as connection:
            rows = connection.execute(
                """
                SELECT * FROM worker_inbox
                WHERE parent_task_id = ? AND state = 'closing'
                ORDER BY staged_at ASC, task_id ASC
                """,
                (parent_task_id,),
            ).fetchall()
        return [_inbox_task_from_row(row) for row in rows]

    def count_inbox_followups(self, *, parent_task_id: str) -> int:
        with closing(self._connect()) as connection:
            row = connection.execute(
                """
                SELECT COUNT(*) AS count FROM worker_inbox
                WHERE parent_task_id = ?
                """,
                (parent_task_id,),
            ).fetchone()
        return 0 if row is None else int(row["count"])

    def inbox_conversation_id(self, task_id: str) -> str | None:
        with closing(self._connect()) as connection:
            row = connection.execute(
                "SELECT conversation_id FROM worker_inbox WHERE task_id=?", (task_id,)
            ).fetchone()
        return row[0] if row else None

    def inbox_message_id(self, task_id: str) -> int | None:
        with closing(self._connect()) as connection:
            row = connection.execute(
                """SELECT COALESCE(json_extract(task_payload_json,'$.envelope.reply_channel.metadata.message_id'),
                                  json_extract(task_payload_json,'$.message_id'))
                   FROM worker_inbox WHERE task_id=?""",
                (task_id,),
            ).fetchone()
        return row[0] if row and isinstance(row[0], int) and row[0] > 0 else None

    def get_inbox_task(self, *, task_id: str) -> InboxTask | None:
        with closing(self._connect()) as connection:
            row = connection.execute(
                """SELECT * FROM worker_inbox WHERE task_id = ?
                   AND json_type(task_payload_json,'$.envelope')='object'""",
                (task_id,),
            ).fetchone()
        return None if row is None else _inbox_task_from_row(row)

    def append_run(self, record: RunRecord) -> None:
        payload = record.to_dict()
        with self._transaction() as connection:
            connection.execute(
                """
                INSERT INTO run_records (
                    run_id,
                    envelope_id,
                    source,
                    workflow,
                    latency_ms,
                    result_status,
                    created_at,
                    schema_version,
                    work_item_id
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    payload["run_id"],
                    payload["envelope_id"],
                    payload["source"],
                    payload["workflow"],
                    payload["latency_ms"],
                    payload["result_status"],
                    payload["created_at"],
                    payload["schema_version"],
                    record.work_item_id,
                ),
            )

    def list_runs(self) -> list[RunRecord]:
        with closing(self._connect()) as connection:
            rows = connection.execute(
                "SELECT * FROM run_records ORDER BY created_at ASC"
            ).fetchall()

        return [_run_from_row(row) for row in rows]

    def list_work_item_overview(self) -> list[dict[str, object]]:
        """Small rows for the landing page, without loading run transcripts."""
        with closing(self._connect()) as connection:
            rows = connection.execute(
                """SELECT item.work_item_id, item.origin_conversation_id,
                          item.preferred_reply_json, item.model_tier, item.explicit_finish,
                          item.created_at, COALESCE(runs.run_count, 0) AS run_count,
                          runs.last_run_at,
                          COALESCE(queue.queued, 0) AS queued,
                          COALESCE(queue.running, 0) AS running,
                          queue.oldest_queued_at
                   FROM work_items AS item
                   LEFT JOIN (
                       SELECT work_item_id, COUNT(*) AS run_count,
                              MAX(created_at) AS last_run_at
                       FROM run_records WHERE source != 'internal'
                       GROUP BY work_item_id
                   ) AS runs ON runs.work_item_id = item.work_item_id
                   LEFT JOIN (
                       SELECT work_item_id,
                              SUM(CASE WHEN state IN ('triage_pending', 'pending', 'attached', 'quota_interrupted') THEN 1 ELSE 0 END) AS queued,
                              SUM(CASE WHEN state IN ('active', 'closing') THEN 1 ELSE 0 END) AS running,
                              MIN(CASE WHEN state IN ('triage_pending', 'pending', 'attached', 'quota_interrupted') THEN staged_at END) AS oldest_queued_at
                       FROM worker_inbox GROUP BY work_item_id
                   ) AS queue ON queue.work_item_id = item.work_item_id
                   ORDER BY COALESCE(runs.last_run_at, item.created_at) DESC"""
            ).fetchall()
        return [
            {
                "work_item_id": row["work_item_id"],
                "origin_conversation_id": row["origin_conversation_id"],
                "reply": json.loads(row["preferred_reply_json"]),
                "model_tier": row["model_tier"],
                "explicit_finish": bool(row["explicit_finish"]),
                "created_at": row["created_at"],
                "run_count": row["run_count"],
                "last_run_at": row["last_run_at"],
                "queued": row["queued"],
                "running": row["running"],
                "oldest_queued_at": row["oldest_queued_at"],
            }
            for row in rows
        ]

    def list_work_item_run_cards(
        self, *, work_item_id: str, limit: int
    ) -> list[dict[str, object]]:
        return self.list_run_cards(limit=limit, work_item_id=work_item_id)

    def list_run_cards(
        self,
        *,
        limit: int,
        work_item_id: str | None = None,
        status: str | None = None,
        source: str | None = None,
        since: str | None = None,
    ) -> list[dict[str, object]]:
        """Newest runs first; internal runs only when ``source='internal'``."""
        if limit <= 0:
            raise ValueError("limit must be positive")
        clauses = ["run.source = ?" if source else "run.source != 'internal'"]
        params: list[object] = [source] if source else []
        for clause, value in (
            ("run.work_item_id = ?", work_item_id),
            ("run.result_status = ?", status),
            ("run.created_at >= ?", since),
        ):
            if value:
                clauses.append(clause)
                params.append(value)
        with closing(self._connect()) as connection:
            rows = connection.execute(
                f"""SELECT run.run_id, run.created_at, run.result_status,
                          run.latency_ms, run.source, run.work_item_id,
                          json_extract(audit.detail_json, '$.task_id') AS task_id,
                          json_extract(audit.detail_json, '$.executed_model_tier')
                              AS executed_model_tier,
                          json_extract(audit.detail_json, '$.attempt_count')
                              AS attempt_count,
                          json_extract(audit.detail_json, '$.reason_codes')
                              AS reason_codes_json,
                          json_extract(audit.detail_json, '$.last_error') AS last_error,
                          json_extract(audit.detail_json, '$.last_error_stage')
                              AS last_error_stage,
                          json_extract(audit.detail_json, '$.execution_result.errors')
                              AS execution_errors_json,
                          json_extract(activity.detail_json, '$.content') AS request_content
                   FROM run_records AS run
                   LEFT JOIN audit_events AS audit ON audit.event_id = (
                       SELECT MAX(event_id) FROM audit_events WHERE run_id = run.run_id
                   )
                   LEFT JOIN worker_activity_events AS activity ON activity.activity_id = (
                       SELECT MIN(activity_id) FROM worker_activity_events
                       WHERE task_id = json_extract(audit.detail_json, '$.task_id')
                         AND phase = 'task_received'
                   )
                   WHERE {" AND ".join(clauses)}
                   ORDER BY run.created_at DESC LIMIT ?""",
                (*params, limit),
            ).fetchall()
            cards = [dict(row) for row in rows]
            task_ids = sorted({c["task_id"] for c in cards if c["task_id"]})
            usage = (
                {
                    row["run_id"]: row
                    for row in connection.execute(
                        f"""SELECT run_id, MAX(model) AS model,
                                  SUM(input_tokens) AS input_tokens,
                                  SUM(cached_input_tokens) AS cached_input_tokens,
                                  SUM(output_tokens) AS output_tokens,
                                  SUM(reasoning_output_tokens) AS reasoning_output_tokens,
                                  SUM(COALESCE(total_tokens,
                                               input_tokens + output_tokens))
                                      AS total_tokens
                           FROM model_token_usage
                           WHERE task_id IN ({",".join("?" * len(task_ids))})
                             AND run_id IS NOT NULL
                           GROUP BY run_id""",
                        task_ids,
                    )
                }
                if task_ids
                else {}
            )
        for card in cards:
            card["reason_codes"] = _json_strings(card.pop("reason_codes_json"))
            card["execution_errors"] = _json_strings(card.pop("execution_errors_json"))
            row = usage.get(card["run_id"])
            card["model"] = row["model"] if row else None
            card["tokens"] = (
                {
                    key: row[key]
                    for key in (
                        "input_tokens",
                        "cached_input_tokens",
                        "output_tokens",
                        "reasoning_output_tokens",
                        "total_tokens",
                    )
                }
                if row
                else None
            )
        return cards

    def dismiss_dead_letter(self, dead_letter_id: int) -> bool:
        """Acknowledge a dead letter without changing its run or retrying it."""
        with closing(self._connect()) as connection, connection:
            return (
                connection.execute(
                    "UPDATE dead_letters SET status = 'dismissed' "
                    "WHERE dead_letter_id = ? AND status IN ('pending', 'dismissed')",
                    (dead_letter_id,),
                ).rowcount
                > 0
            )

    def list_dead_letters(self, *, limit: int) -> list[dict[str, object]]:
        """Dead letters without the envelope body, newest first."""
        if limit <= 0:
            raise ValueError("limit must be positive")
        with closing(self._connect()) as connection:
            rows = connection.execute(
                """SELECT dead.dead_letter_id, dead.run_id, dead.reason_codes_json,
                          dead.last_error, dead.attempt_count, dead.status,
                          dead.created_at, dead.replayed_run_id, dead.work_item_id,
                          json_extract(dead.envelope_json, '$.id') AS envelope_id,
                          json_extract(dead.envelope_json, '$.source') AS source,
                          json_extract(dead.envelope_json, '$.received_at')
                              AS received_at,
                          json_extract(dead.envelope_json, '$.reply_channel.type')
                              AS reply_channel_type,
                          json_extract(dead.envelope_json, '$.reply_channel.target')
                              AS reply_channel_target,
                          json_extract(audit.detail_json, '$.task_id') AS task_id
                   FROM dead_letters AS dead
                   LEFT JOIN audit_events AS audit ON audit.event_id = (
                       SELECT MAX(event_id) FROM audit_events WHERE run_id = dead.run_id
                   )
                   ORDER BY dead.dead_letter_id DESC LIMIT ?""",
                (limit,),
            ).fetchall()
        letters = []
        for row in rows:
            letter = dict(row)
            letter["reason_codes"] = json.loads(letter.pop("reason_codes_json"))
            letters.append(letter)
        return letters

    def egress_outbox_summary(self) -> dict[str, object]:
        with closing(self._connect()) as connection:
            row = connection.execute(
                """SELECT COUNT(*) AS pending, MIN(created_at) AS oldest_created_at
                   FROM egress_outbox WHERE publish_state = 'pending_publish'"""
            ).fetchone()
        return {
            "pending": row["pending"],
            "oldest_created_at": row["oldest_created_at"],
        }

    def list_worker_activity_since(
        self, *, task_id: str, after_id: int, limit: int = 100
    ) -> list[dict[str, object]]:
        if not task_id or after_id < 0 or limit <= 0:
            raise ValueError("invalid activity query")
        with closing(self._connect()) as connection:
            rows = connection.execute(
                """SELECT activity_id, occurred_at, phase, summary, detail_json,
                          run_id
                   FROM worker_activity_events
                   WHERE task_id = ? AND activity_id > ? AND is_internal = 0
                   ORDER BY activity_id LIMIT ?""",
                (task_id, after_id, limit),
            ).fetchall()
        return [
            {
                "activity_id": row["activity_id"],
                "occurred_at": row["occurred_at"],
                "phase": row["phase"],
                "summary": row["summary"],
                "detail": transcripts.read(self._db_path, row),
                "run_id": row["run_id"],
            }
            for row in rows
        ]

    def get_run(self, *, run_id: str) -> RunRecord | None:
        if not run_id:
            raise ValueError("run_id is required")
        with closing(self._connect()) as connection:
            row = connection.execute(
                "SELECT * FROM run_records WHERE run_id = ?",
                (run_id,),
            ).fetchone()
        if row is None:
            return None
        return _run_from_row(row)

    def append_audit_event(self, event: AuditEvent) -> None:
        payload = event.to_dict()
        with self._transaction() as connection:
            connection.execute(
                """
                INSERT INTO audit_events (
                    run_id,
                    envelope_id,
                    source,
                    workflow,
                    result_status,
                    detail_json,
                    created_at,
                    schema_version,
                    work_item_id
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?,
                    (SELECT work_item_id FROM run_records WHERE run_id = ?))
                """,
                (
                    payload["run_id"],
                    payload["envelope_id"],
                    payload["source"],
                    payload["workflow"],
                    payload["result_status"],
                    json.dumps(payload["detail"], sort_keys=True),
                    payload["created_at"],
                    payload["schema_version"],
                    payload["run_id"],
                ),
            )

    def list_audit_events(self) -> list[AuditEvent]:
        with closing(self._connect()) as connection:
            rows = connection.execute(
                "SELECT * FROM audit_events ORDER BY event_id ASC"
            ).fetchall()

        return [_audit_event_from_row(row) for row in rows]

    def get_audit_event_for_run(self, *, run_id: str) -> AuditEvent | None:
        if not run_id:
            raise ValueError("run_id is required")
        with closing(self._connect()) as connection:
            row = connection.execute(
                """
                SELECT *
                FROM audit_events
                WHERE run_id = ?
                ORDER BY event_id DESC
                LIMIT 1
                """,
                (run_id,),
            ).fetchone()
        if row is None:
            return None
        return _audit_event_from_row(row)

    def append_dead_letter(
        self,
        *,
        run_id: str,
        envelope: TaskEnvelope,
        reason_codes: list[str],
        last_error: str | None,
        attempt_count: int,
    ) -> int:
        if not run_id:
            raise ValueError("run_id is required")
        if not reason_codes:
            raise ValueError("reason_codes are required")
        if attempt_count <= 0:
            raise ValueError("attempt_count must be positive")
        payload = envelope.to_dict()
        created_at = format_utc(datetime.now(timezone.utc))
        with self._transaction() as connection:
            cursor = connection.execute(
                """
                INSERT INTO dead_letters (
                    run_id,
                    envelope_json,
                    reason_codes_json,
                    last_error,
                    attempt_count,
                    status,
                    created_at,
                    replayed_run_id,
                    schema_version,
                    work_item_id
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?,
                    (SELECT work_item_id FROM run_records WHERE run_id = ?))
                """,
                (
                    run_id,
                    json.dumps(payload, sort_keys=True),
                    json.dumps(reason_codes),
                    last_error,
                    attempt_count,
                    "pending",
                    created_at,
                    None,
                    payload["schema_version"],
                    run_id,
                ),
            )
        if cursor.lastrowid is None:
            raise RuntimeError("failed to retrieve dead letter ID after insert")
        return cursor.lastrowid

    def queue_egress_outbox_event(self, message: EgressQueueMessage) -> None:
        if message.sequence is None:
            raise ValueError("sequence is required")
        now = format_utc(datetime.now(timezone.utc))
        with self._transaction() as connection:
            connection.execute(
                """
                INSERT OR IGNORE INTO egress_outbox (
                    event_id,
                    task_id,
                    sequence,
                    event_kind,
                    payload_json,
                    publish_state,
                    created_at,
                    updated_at,
                    work_item_id
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?,
                    (SELECT work_item_id FROM work_item_events WHERE task_id = ?))
                """,
                (
                    message.event_id,
                    message.task_id,
                    message.sequence,
                    message.event_kind,
                    json.dumps(message.to_dict(), sort_keys=True),
                    "pending_publish",
                    now,
                    now,
                    message.task_id,
                ),
            )

    def mark_egress_outbox_event_acked(self, *, event_id: str) -> None:
        if not event_id:
            raise ValueError("event_id is required")
        now = format_utc(datetime.now(timezone.utc))
        with self._transaction() as connection:
            connection.execute(
                """
                UPDATE egress_outbox
                SET publish_state = ?, updated_at = ?
                WHERE event_id = ?
                """,
                ("acked", now, event_id),
            )

    def list_replayable_egress_outbox_events(self) -> list[EgressQueueMessage]:
        with closing(self._connect()) as connection:
            rows = connection.execute(
                """
                SELECT payload_json
                FROM egress_outbox
                WHERE publish_state = 'pending_publish'
                ORDER BY task_id ASC, sequence ASC, created_at ASC
                """
            ).fetchall()
        return [
            EgressQueueMessage.from_dict(json.loads(row["payload_json"]))
            for row in rows
        ]

    def append_worker_activity(
        self,
        *,
        occurred_at: datetime,
        phase: str,
        summary: str,
        detail: dict[str, object],
        task_id: str | None = None,
        envelope_id: str | None = None,
        run_id: str | None = None,
        source: str | None = None,
        workflow: str | None = None,
        is_internal: bool = False,
    ) -> None:
        if not phase:
            raise ValueError("phase is required")
        if not summary:
            raise ValueError("summary is required")
        detail_json = json.dumps(detail, sort_keys=True)
        usage = token_usage.prepare(phase, detail)
        if (
            phase in transcripts.OUTPUT
            and run_id
            and task_id
            and os.environ.get("CHATTING_INLINE_TRANSCRIPTS") != "1"
        ):
            file = transcripts.path(self._db_path, run_id)
            try:
                if not file.exists():
                    # Register before writing so a crash cannot orphan the file.
                    with self._transaction() as connection:
                        connection.execute(
                            "INSERT OR IGNORE INTO transcript_files(run_id, task_id) VALUES (?, ?)",
                            (run_id, task_id),
                        )
                detail_json = transcripts.append(file, detail_json)
            except OSError:
                transcripts.LOGGER.exception(
                    "Transcript write failed for %s, storing inline", file
                )
        with self._transaction() as connection:
            cursor = connection.execute(
                """
                INSERT INTO worker_activity_events (
                    occurred_at,
                    task_id,
                    envelope_id,
                    run_id,
                    source,
                    workflow,
                    phase,
                    summary,
                    detail_json,
                    is_internal,
                    work_item_id
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                    COALESCE(
                        (SELECT work_item_id FROM work_item_events WHERE task_id = ?),
                        (SELECT work_item_id FROM run_records WHERE run_id = ?)
                    ))
                """,
                (
                    format_utc(occurred_at),
                    task_id,
                    envelope_id,
                    run_id,
                    source,
                    workflow,
                    phase,
                    summary,
                    detail_json,
                    1 if is_internal else 0,
                    task_id,
                    run_id,
                ),
            )
            if phase == "task_finished" and run_id:
                connection.execute(
                    "UPDATE transcript_files SET finished_at=? WHERE run_id=?",
                    (format_utc(occurred_at), run_id),
                )
            if usage is not None:
                event = connection.execute(
                    """SELECT activity_id, occurred_at, task_id, work_item_id, run_id, phase
                       FROM worker_activity_events WHERE activity_id = ?""",
                    (cursor.lastrowid,),
                ).fetchone()
                token_usage.project(connection, event, usage)

    def count_conversation_bundle_main_reply_egress_events(
        self, *, parent_task_id: str
    ) -> int:
        """Count visible replies for a task and any follow-ups it absorbed.

        A current reply after ``main_reply`` claims a newer Telegram turn is
        deliberately scoped to that follow-up task.  It nevertheless resolves
        the original task's conversation bundle, so recovery must treat it as
        a visible reply for the parent too.
        """
        if not parent_task_id:
            raise ValueError("parent_task_id is required")
        with closing(self._connect()) as connection:
            rows = connection.execute(
                """
                SELECT task_id
                FROM worker_inbox
                WHERE task_id = ? OR parent_task_id = ?
                """,
                (parent_task_id, parent_task_id),
            ).fetchall()
        task_ids = [parent_task_id, *(str(row["task_id"]) for row in rows)]
        return self._count_main_reply_egress_events(task_ids=task_ids)

    def _count_main_reply_egress_events(self, *, task_ids: list[str]) -> int:
        if not task_ids:
            return 0
        placeholders = ", ".join("?" for _ in task_ids)
        with closing(self._connect()) as connection:
            rows = connection.execute(
                f"""
                SELECT detail_json
                FROM worker_activity_events
                WHERE task_id IN ({placeholders}) AND phase = 'egress_incremental'
                """,
                task_ids,
            ).fetchall()
        count = 0
        for row in rows:
            detail = json.loads(row["detail_json"])
            if detail.get("publish_source") == "main_reply":
                count += 1
        return count

    def list_recent_worker_activity(
        self,
        *,
        limit: int,
        include_internal: bool = False,
    ) -> list[dict[str, object]]:
        if limit <= 0:
            raise ValueError("limit must be positive")
        return self._list_activity(
            where="1",
            params=(limit,),
            include_internal=include_internal,
            tail="ORDER BY occurred_at DESC, activity_id DESC LIMIT ?",
        )

    def list_worker_activity_for_task(
        self,
        *,
        task_id: str,
        envelope_id: str,
        include_internal: bool = False,
    ) -> list[dict[str, object]]:
        """Return all activity for an in-flight task, in event order."""
        if not task_id:
            raise ValueError("task_id is required")
        if not envelope_id:
            raise ValueError("envelope_id is required")
        return self._list_activity(
            where="task_id = ? AND envelope_id = ?",
            params=(task_id, envelope_id),
            include_internal=include_internal,
            tail="ORDER BY occurred_at ASC, activity_id ASC",
        )

    def _list_activity(
        self,
        *,
        where: str,
        params: tuple[object, ...],
        include_internal: bool,
        tail: str,
    ) -> list[dict[str, object]]:
        query = f"SELECT {_ACTIVITY_COLUMNS} FROM worker_activity_events WHERE {where}"
        if not include_internal:
            query += " AND is_internal = 0"
        with closing(self._connect()) as connection:
            rows = connection.execute(f"{query} {tail}", params).fetchall()
        return [_activity_from_row(self._db_path, row) for row in rows]


def _run_from_row(row: sqlite3.Row) -> RunRecord:
    return RunRecord(
        run_id=row["run_id"],
        envelope_id=row["envelope_id"],
        source=row["source"],
        workflow=row["workflow"],
        latency_ms=row["latency_ms"],
        result_status=row["result_status"],
        created_at=parse_utc(row["created_at"]),
        schema_version=row["schema_version"],
        work_item_id=row["work_item_id"],
    )


def _audit_event_from_row(row: sqlite3.Row) -> AuditEvent:
    return AuditEvent(
        run_id=row["run_id"],
        envelope_id=row["envelope_id"],
        source=row["source"],
        workflow=row["workflow"],
        result_status=row["result_status"],
        detail=json.loads(row["detail_json"]),
        created_at=parse_utc(row["created_at"]),
        schema_version=row["schema_version"],
    )


_ACTIVITY_COLUMNS = (
    "activity_id, occurred_at, task_id, envelope_id, run_id, source, workflow, "
    "phase, summary, detail_json, is_internal"
)


def _activity_from_row(db: str, row: sqlite3.Row) -> dict[str, object]:
    return {
        "activity_id": row["activity_id"],
        "occurred_at": row["occurred_at"],
        "task_id": row["task_id"],
        "envelope_id": row["envelope_id"],
        "run_id": row["run_id"],
        "source": row["source"],
        "workflow": row["workflow"],
        "phase": row["phase"],
        "summary": row["summary"],
        "detail": transcripts.read(db, row),
        "is_internal": bool(row["is_internal"]),
    }


def _positive_metadata_int(metadata: dict[str, object], key: str) -> int | None:
    value = metadata.get(key)
    if isinstance(value, int) and not isinstance(value, bool) and value > 0:
        return value
    if isinstance(value, float) and value > 0 and value.is_integer():
        return int(value)
    return None


def _serialize_attachments(attachments: list[AttachmentRef]) -> str:
    return json.dumps(
        [
            {"uri": attachment.uri, "name": attachment.name}
            for attachment in attachments
        ],
        sort_keys=True,
    )


def _telegram_history_turn_from_row(row: sqlite3.Row) -> TelegramHistoryTurn:
    raw_attachments = json.loads(row["attachments_json"])
    attachments = [
        AttachmentRef(uri=str(item["uri"]), name=item.get("name"))
        for item in raw_attachments
    ]
    return TelegramHistoryTurn(
        target=str(row["target"]),
        topic_id=int(row["topic_id"]) if row["topic_id"] is not None else None,
        message_id=int(row["message_id"]),
        reply_to_message_id=(
            int(row["reply_to_message_id"])
            if row["reply_to_message_id"] is not None
            else None
        ),
        role=cast(Literal["user", "assistant"], str(row["role"])),
        sender=str(row["sender"]) if row["sender"] is not None else None,
        content=str(row["content"]) if row["content"] is not None else None,
        attachments=attachments,
        occurred_at=parse_utc(str(row["occurred_at"])),
        task_id=str(row["task_id"]) if row["task_id"] is not None else None,
        event_id=str(row["event_id"]) if row["event_id"] is not None else None,
    )


def _conversation_route(task_message: TaskQueueMessage) -> tuple[str, str]:
    """Return the transport mapping used to look up an opaque conversation ID.

    Conversation IDs deliberately do not encode Telegram identity. A later route
    can therefore point email, web, or another transport at the same ID without
    changing inbox rows or the reply-time claiming protocol.
    """
    reply = task_message.envelope.reply_channel
    thread_metadata = {
        key: reply.metadata[key]
        for key in ("message_thread_id", "thread_id")
        if key in reply.metadata
    }
    route_key = json.dumps(
        {"target": reply.target, "thread": thread_metadata}, sort_keys=True
    )
    return reply.type, route_key


def _inbox_task_from_row(
    row: sqlite3.Row,
    *,
    state: str | None = None,
    parent_task_id: str | None = None,
) -> InboxTask:
    return InboxTask(
        task_message=TaskQueueMessage.from_dict(json.loads(row["task_payload_json"])),
        conversation_id=str(row["conversation_id"]),
        work_item_id=str(row["work_item_id"]) if row["work_item_id"] else None,
        state=state or str(row["state"]),
        parent_task_id=(
            parent_task_id
            if parent_task_id is not None
            else (
                str(row["parent_task_id"])
                if row["parent_task_id"] is not None
                else None
            )
        ),
    )


def _json_safe_dict(value: dict[str, object]) -> dict[str, object]:
    return json.loads(json.dumps(value, sort_keys=True))


def _json_strings(raw: object) -> list[str]:
    if not isinstance(raw, str):
        return []
    try:
        value = json.loads(raw)
    except ValueError:
        return []
    return (
        [item for item in value if isinstance(item, str)]
        if isinstance(value, list)
        else []
    )
