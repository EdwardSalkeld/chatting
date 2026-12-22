"""Worker-owned database maintenance; no executor or external service required."""

from __future__ import annotations

import json
import logging
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from time import monotonic

from app.state import transcripts
from app.timefmt import format_utc

LOGGER = logging.getLogger(__name__)


@dataclass
class _Timing:
    batches: int = 0
    wait: float = 0
    max_wait: float = 0
    hold: float = 0
    max_hold: float = 0
    longest_start: datetime | None = None

    @contextmanager
    def batch(self, connection: sqlite3.Connection) -> Iterator[None]:
        acquired = None
        wall_start = None
        try:
            with connection:
                start = monotonic()
                try:
                    connection.execute("BEGIN IMMEDIATE")
                finally:
                    finished = monotonic()
                    waited = finished - start
                    self.wait += waited
                    self.max_wait = max(self.max_wait, waited)
                acquired = finished
                wall_start = datetime.now(timezone.utc)
                self.batches += 1
                yield
        finally:
            # Include commit or rollback. A failed BEGIN only contributes wait time.
            if acquired is not None:
                held = monotonic() - acquired
                self.hold += held
                if held > self.max_hold:
                    self.max_hold = held
                    self.longest_start = wall_start


@contextmanager
def _phase(name: str) -> Iterator[_Timing]:
    timing = _Timing()
    start = monotonic()
    status = "ok"
    try:
        yield timing
    except Exception as exc:
        status = getattr(exc, "sqlite_errorname", type(exc).__name__)
        raise
    finally:
        LOGGER.log(
            logging.INFO if status == "ok" else logging.WARNING,
            "worker_maintenance_phase phase=%s status=%s batches=%d elapsed_ms=%.3f "
            "wait_ms=%.3f max_wait_ms=%.3f hold_ms=%.3f max_hold_ms=%.3f longest_start=%s",
            name,
            status,
            timing.batches,
            (monotonic() - start) * 1000,
            timing.wait * 1000,
            timing.max_wait * 1000,
            timing.hold * 1000,
            timing.max_hold * 1000,
            timing.longest_start.isoformat() if timing.longest_start else "-",
        )


def strip_audit_transcripts(
    connection: sqlite3.Connection, *, batch_size: int = 100
) -> int:
    """Remove only persisted stdout/stderr; restartable with bounded write locks."""
    if batch_size <= 0:
        raise ValueError("batch_size must be positive")
    with _phase("audit_transcripts_removed") as timing:
        high_water = connection.execute(
            "SELECT COALESCE(max(event_id), 0) FROM audit_events"
        ).fetchone()[0]
        after_id = 0
        changed = 0
        while after_id < high_water:
            with timing.batch(connection):
                ids = connection.execute(
                    """SELECT event_id FROM audit_events
                       WHERE event_id > ? AND event_id <= ?
                       ORDER BY event_id LIMIT ?""",
                    (after_id, high_water, batch_size),
                ).fetchall()
                if not ids:
                    break
                last_id = ids[-1][0]
                changed += connection.execute(
                    """UPDATE audit_events
                       SET detail_json = json_remove(detail_json,
                           '$.execution_result.stdout', '$.execution_result.stderr')
                       WHERE event_id > ? AND event_id <= ? AND (
                           json_type(detail_json, '$.execution_result.stdout') IS NOT NULL
                           OR json_type(detail_json, '$.execution_result.stderr') IS NOT NULL
                       )""",
                    (after_id, last_id),
                ).rowcount
            after_id = last_id
    return changed


def _prune_batches(
    connection: sqlite3.Connection,
    table: str,
    predicate: str,
    cutoff: str,
    batch_size: int,
    *,
    update: str | None = None,
) -> int:
    """Scan once without the writer lock, then recheck only selected rows."""
    change = (
        f"UPDATE {table} NOT INDEXED SET {update}"
        if update
        else f"DELETE FROM {table} NOT INDEXED"
    )
    changed = 0
    after = None
    with _phase(table) as timing:
        while True:
            # Table and predicate come from the fixed retention rules below.
            # Finish the read before BEGIN IMMEDIATE so the recheck sees fresh state.
            # Stay in rowid order. The outbox state index would otherwise
            # sort the remaining acknowledged rows again for each batch.
            seek = "" if after is None else "rowid > :after AND "
            rows = connection.execute(
                f"SELECT rowid FROM {table} NOT INDEXED WHERE {seek}({predicate}) "
                "ORDER BY rowid LIMIT :limit",
                {"after": after, "cutoff": cutoff, "limit": batch_size},
            ).fetchall()
            if not rows:
                break
            # One bound parameter even for large CLI batches.
            ids = json.dumps([row[0] for row in rows])
            with timing.batch(connection):
                changed += connection.execute(
                    f"{change} "
                    f"WHERE rowid IN (SELECT value FROM json_each(:ids)) AND ({predicate})",
                    {"ids": ids, "cutoff": cutoff},
                ).rowcount
            # A candidate can become protected before the write. Advance by
            # selected rows even when the entire batch was spared.
            if len(rows) < batch_size:
                break
            after = rows[-1][0]
    return changed


def prune_worker_diagnostics(
    connection: sqlite3.Connection,
    *,
    retention_days: int,
    now: datetime | None = None,
    batch_size: int = 100,
) -> dict[str, int]:
    """Expire diagnostic rows, protecting all unfinished inbox tasks.

    Run records are terminal outcomes. Delete these before their audit task links;
    every batch rechecks inbox state under the same lock as the deletion.
    Delivery, deduplication, conversations, token accounting and workspaces have
    independent lifetimes and are deliberately outside this operation.
    """
    if retention_days <= 0 or batch_size <= 0:
        raise ValueError("retention_days and batch_size must be positive")
    cutoff = format_utc(
        (now or datetime.now(timezone.utc)) - timedelta(days=retention_days)
    )
    predicates = {
        "run_records": """julianday(created_at) < julianday(:cutoff) AND NOT EXISTS (
            SELECT 1 FROM audit_events AS audit
            JOIN worker_inbox AS inbox
              ON inbox.task_id = json_extract(audit.detail_json, '$.task_id')
            WHERE audit.run_id = run_records.run_id AND inbox.state != 'completed'
        )""",
        "dead_letters": """julianday(created_at) < julianday(:cutoff) AND NOT EXISTS (
            SELECT 1 FROM run_records AS run WHERE run.run_id = dead_letters.run_id
        ) AND NOT EXISTS (
            SELECT 1 FROM audit_events AS audit
            JOIN worker_inbox AS inbox
              ON inbox.task_id = json_extract(audit.detail_json, '$.task_id')
            WHERE audit.run_id = dead_letters.run_id AND inbox.state != 'completed'
        )""",
        "audit_events": """julianday(created_at) < julianday(:cutoff) AND NOT EXISTS (
            SELECT 1 FROM worker_inbox AS inbox
            WHERE inbox.task_id = json_extract(audit_events.detail_json, '$.task_id')
              AND inbox.state != 'completed'
        )""",
        "worker_activity_events": """julianday(occurred_at) < julianday(:cutoff)
            AND NOT EXISTS (SELECT 1 FROM worker_inbox AS inbox
                WHERE inbox.task_id = worker_activity_events.task_id
                  AND inbox.state != 'completed')""",
    }
    has_files = connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='transcript_files'"
    ).fetchone()
    if has_files:
        predicates["worker_activity_events"] += """
            AND NOT EXISTS (SELECT 1 FROM transcript_files f
                LEFT JOIN worker_inbox i ON i.task_id=f.task_id
                WHERE f.run_id=worker_activity_events.run_id
                  AND (COALESCE(f.finished_at,i.updated_at) IS NULL
                       OR julianday(COALESCE(f.finished_at,i.updated_at)) >= julianday(:cutoff)))"""
    counts = {
        table: _prune_batches(connection, table, predicate, cutoff, batch_size)
        for table, predicate in predicates.items()
    }
    if has_files and (removed := transcripts.expire(connection, cutoff)):
        counts["transcript_files"] = removed
    return counts


def maintain_worker(
    connection: sqlite3.Connection, *, retention_days: int, now: datetime | None = None
) -> dict[str, int]:
    if retention_days <= 0:
        raise ValueError("retention days must be positive")
    now = now or datetime.now(timezone.utc)
    counts = prune_worker_diagnostics(
        connection, retention_days=retention_days, now=now
    )
    cutoff = format_utc(now - timedelta(days=retention_days))
    counts["egress_outbox"] = _prune_batches(
        connection,
        "egress_outbox",
        """publish_state = 'acked' AND julianday(updated_at) < julianday(:cutoff)
           AND NOT EXISTS (SELECT 1 FROM worker_inbox AS inbox
               WHERE inbox.task_id = egress_outbox.task_id AND inbox.state != 'completed')""",
        cutoff,
        100,
    )
    counts["worker_inbox"] = _prune_batches(
        connection,
        "worker_inbox",
        _COMPACTABLE,
        cutoff,
        100,
        update="""task_payload_json = CASE
          WHEN json_type(task_payload_json, '$.envelope.reply_channel.metadata.message_id')='integer'
          THEN json_object('message_id',json_extract(task_payload_json,'$.envelope.reply_channel.metadata.message_id'))
          ELSE '{}' END""",
    )
    return counts


# A completed row is still the deduplication record. A compact row has no
# envelope. Both the report and the locked recheck use the same eligibility.
_COMPACTABLE = """
    state='completed' AND lease_owner IS NULL
    AND julianday(updated_at) < julianday(:cutoff)
    AND CASE WHEN json_valid(task_payload_json)
             THEN json_type(task_payload_json,'$.envelope')='object' ELSE 0 END
    AND NOT EXISTS (SELECT 1 FROM task_deliveries d WHERE d.task_id=worker_inbox.task_id)
    AND NOT EXISTS (SELECT 1 FROM egress_outbox e
                    WHERE e.task_id=worker_inbox.task_id AND e.publish_state!='acked')
    AND NOT EXISTS (SELECT 1 FROM worker_inbox child
                    WHERE child.parent_task_id=worker_inbox.task_id AND child.state!='completed')
    AND NOT EXISTS (SELECT 1 FROM worker_inbox parent
                    WHERE parent.task_id=worker_inbox.parent_task_id AND parent.state!='completed')
"""


def inspect_inbox(
    connection: sqlite3.Connection, cutoff: str
) -> dict[str, dict[str, int]]:
    """Measure candidate payloads without loading message bodies into Python."""
    rows = connection.execute(
        f"""
        SELECT CASE
          WHEN ({_COMPACTABLE}) IS NOT TRUE THEN 'protected'
          WHEN json_extract(task_payload_json,'$.envelope.source')='internal'
            AND json_extract(task_payload_json,'$.envelope.reply_channel.type')='internal'
            AND json_extract(task_payload_json,'$.envelope.reply_channel.target')='heartbeat'
            THEN 'heartbeat'
          ELSE 'other'
        END AS category, count(*), sum(length(CAST(task_payload_json AS BLOB)))
        FROM worker_inbox GROUP BY category
    """,
        {"cutoff": cutoff},
    )
    return {category: {"rows": count, "bytes": size} for category, count, size in rows}
