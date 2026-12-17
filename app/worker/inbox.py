"""Manage bounded BBMB deliveries for the worker supervisor pool."""

from __future__ import annotations

import json
import logging
import time
from dataclasses import dataclass, field
from threading import Event, Thread

from app.broker import (
    BBMBQueueAdapter,
    InvalidPickedPayload,
    TASK_QUEUE_NAME,
    TaskQueueMessage,
)
from app.broker.local_bbmb_client import DEFAULT_IO_TIMEOUT_SECONDS, NotFoundError
from app.state import SQLiteStateStore
from app.worker.activity import WorkerActivityMonitor
from app.worker.notification_triage import NotificationTriage
from app.worker.runtime import build_completion_egress_messages

HEARTBEATS = "chatting.heartbeats.v1"
LOGGER = logging.getLogger(__name__)


@dataclass
class InboxCollector:
    broker: BBMBQueueAdapter
    store: SQLiteStateStore
    activity_monitor: WorkerActivityMonitor
    pickup_timeout_seconds: int
    notification_triage: NotificationTriage | None = None
    capacity: int = 8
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

    def acknowledge_completed(self) -> None:
        for row in self.store.completed_deliveries():
            if row["expires"] > time.time():
                try:
                    self.broker.ack(row["queue"], row["guid"], row["receipt"])
                except Exception as exc:
                    if not isinstance(exc.__cause__, NotFoundError):
                        LOGGER.warning("worker_ack_failed guid=%s", row["guid"])
                        continue
            # An expired or uncertain delete is reconciled on redelivery.
            self.store.forget_delivery(row["guid"], row["receipt"])

    def collect_once(self, queue: str = TASK_QUEUE_NAME) -> bool:
        if queue == TASK_QUEUE_NAME and self.store.codex_quota_blocked():
            return False
        wait = int(queue == TASK_QUEUE_NAME)
        expires = time.time() + self.pickup_timeout_seconds
        # Allow for a delayed request and BBMB's one-second expiry scan.
        if not self.store.begin_pickup(
            queue, self.capacity, expires + wait + DEFAULT_IO_TIMEOUT_SECONDS + 2
        ):
            return False
        try:
            picked = self.broker.pickup_json(
                queue,
                timeout_seconds=self.pickup_timeout_seconds,
                wait_seconds=wait,
            )
        except InvalidPickedPayload as error:
            self._quarantine(
                queue, error.guid, error.receipt, error.reason, error.content
            )
            return True
        if picked is None:
            self.store.end_pickup(queue)
            return False
        try:
            task_message = TaskQueueMessage.from_dict(picked.payload)
        except ValueError, TypeError, KeyError:
            self._quarantine(
                queue,
                picked.guid,
                picked.receipt,
                "invalid_task",
                json.dumps(picked.payload),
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
            task_message,
            broker_guid=picked.guid,
            needs_triage=needs_triage,
            delivery=(queue, picked.receipt, expires),
        )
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

    def _quarantine(
        self, queue: str, guid: str, receipt: str, reason: str, content: str
    ) -> None:
        self.store.quarantine_invalid_task(guid, reason, content)
        LOGGER.error("worker_inbox_quarantined guid=%s reason=%s", guid, reason)
        self.store.end_pickup(queue)
        self.broker.ack(queue, guid, receipt)

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                self.acknowledge_completed()
                heartbeat = self.collect_once(HEARTBEATS)
                if not self.collect_once() and not heartbeat:
                    self._stop.wait(1 if self.store.codex_quota_blocked() else 0.25)
            except Exception:  # noqa: BLE001
                LOGGER.exception("worker_inbox_collection_failed")
                self._stop.wait(1.0)


__all__ = ["InboxCollector"]
