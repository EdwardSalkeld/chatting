"""Durable task collection while an executor owns the worker's main thread."""

from __future__ import annotations

import logging
import json
from dataclasses import dataclass, field
from threading import Event, Thread

from app.broker import (
    BBMBQueueAdapter,
    InvalidPickedPayload,
    TASK_QUEUE_NAME,
    TaskQueueMessage,
)
from app.state import SQLiteStateStore
from app.worker.activity import WorkerActivityMonitor
from app.worker.notification_triage import NotificationTriage
from app.worker.runtime import build_completion_egress_messages

LOGGER = logging.getLogger(__name__)


@dataclass
class InboxCollector:
    broker: BBMBQueueAdapter
    store: SQLiteStateStore
    activity_monitor: WorkerActivityMonitor
    pickup_timeout_seconds: int
    notification_triage: NotificationTriage | None = None
    _stop: Event = field(init=False, default_factory=Event)
    _thread: Thread | None = field(init=False, default=None)
    _triage_thread: Thread | None = field(init=False, default=None)
    _triage_wake: Event = field(init=False, default_factory=Event)

    def start(self) -> None:
        if self._thread is not None:
            raise RuntimeError("inbox collector already started")
        self._thread = Thread(
            target=self._run,
            name="worker-inbox-collector",
            daemon=True,
        )
        self._thread.start()
        self._triage_thread = Thread(
            target=self._run_triage, name="worker-notification-triage", daemon=True
        )
        self._triage_thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._triage_wake.set()
        if self._thread is not None:
            self._thread.join(timeout=2.0)
        if self._triage_thread is not None:
            self._triage_thread.join(timeout=2.0)

    def collect_once(self) -> bool:
        try:
            picked = self.broker.pickup_json(
                TASK_QUEUE_NAME,
                timeout_seconds=self.pickup_timeout_seconds,
                wait_seconds=1,
            )
        except InvalidPickedPayload as error:
            self._quarantine(error.guid, error.receipt, error.reason, error.content)
            return True
        if picked is None:
            return False
        try:
            task_message = TaskQueueMessage.from_dict(picked.payload)
        except ValueError, TypeError, KeyError:
            self._quarantine(
                picked.guid, picked.receipt, "invalid_task", json.dumps(picked.payload)
            )
            return True
        metadata = task_message.envelope.reply_channel.metadata
        needs_triage = bool(
            self.notification_triage is not None
            and task_message.envelope.source == "webhook"
            and metadata.get("github_event") == "issue_comment"
            and metadata.get("notification_candidate") is not None
        )
        inserted = self.store.stage_inbox_task(
            task_message, broker_guid=picked.guid, needs_triage=needs_triage
        )
        # SQLite is the durable handoff point. A redelivered task is already
        # present, so it is equally safe to acknowledge without inserting again.
        self.broker.ack(TASK_QUEUE_NAME, picked.guid, picked.receipt)
        if inserted and not needs_triage:
            self.activity_monitor.record_task_received(task_message=task_message)
        if needs_triage:
            self._triage_wake.set()
        return True

    def triage_once(self) -> bool:
        task = self.store.next_triage_task()
        if task is None:
            return False
        forward = self.notification_triage is None or self.notification_triage.forward(
            task
        )
        completions = (
            [] if forward else build_completion_egress_messages(task_message=task)
        )
        resolved = self.store.resolve_triage(
            task, forward=forward, completions=completions
        )
        if forward and resolved:
            self.activity_monitor.record_task_received(task_message=task)
        return True

    def _run_triage(self) -> None:
        while not self._stop.is_set():
            try:
                if self.triage_once():
                    continue
            except Exception:  # noqa: BLE001
                LOGGER.exception("worker_notification_triage_failed")
            self._triage_wake.wait(1.0)
            self._triage_wake.clear()

    def _quarantine(self, guid: str, receipt: str, reason: str, content: str) -> None:
        self.store.quarantine_invalid_task(guid, reason, content)
        LOGGER.error("worker_inbox_quarantined guid=%s reason=%s", guid, reason)
        self.broker.ack(TASK_QUEUE_NAME, guid, receipt)

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                self.collect_once()
            except Exception:  # noqa: BLE001
                LOGGER.exception("worker_inbox_collection_failed")
                self._stop.wait(1.0)


__all__ = ["InboxCollector"]
