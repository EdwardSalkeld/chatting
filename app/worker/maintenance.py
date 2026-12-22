"""Built-in maintenance tasks issued by the handler's cron scheduler."""

import json
import logging
import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path

from app.models import TaskEnvelope
from app.state.maintenance import maintain_worker
from app.worker.executor.app_server_session import compact_journals

TARGET = "database-maintenance"


def is_maintenance(envelope: TaskEnvelope) -> bool:
    return (
        envelope.source == "internal"
        and envelope.reply_channel.type == "internal"
        and envelope.reply_channel.target == TARGET
    )


def run_maintenance(db_path: str, content: str) -> dict[str, int]:
    policy = json.loads(content)
    if not isinstance(policy, dict):
        raise ValueError("maintenance policy must be an object")
    days = policy.get("retention_days")
    if not isinstance(days, int) or isinstance(days, bool) or days <= 0:
        raise ValueError("maintenance retention days must be a positive integer")
    connection = sqlite3.connect(
        Path(db_path).resolve().as_uri() + "?mode=rw", uri=True, timeout=60
    )
    try:
        now = datetime.now(UTC)
        counts = maintain_worker(connection, retention_days=days, now=now)
        counts["journal_outputs"] = compact_journals(
            connection,
            Path(f"{db_path}.sessions"),
            cutoff=(now - timedelta(days=days)).timestamp(),
        )
    finally:
        connection.close()
    logging.getLogger(__name__).info("worker_database_maintenance counts=%s", counts)
    return counts
