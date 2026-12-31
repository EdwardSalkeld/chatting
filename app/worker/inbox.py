"""Manage bounded BBMB deliveries for the worker supervisor pool."""

from __future__ import annotations

import json
import logging
import time
from bisect import bisect_right
from dataclasses import dataclass, field
from pathlib import Path
from threading import Event, Thread

from app.broker import (
    BBMBQueueAdapter,
    InvalidPickedPayload,
    TASK_QUEUE_NAME,
    TaskQueueMessage,
)
from app.broker.constants import WORK_QUEUE_PREFIX
from app.broker.local_bbmb_client import DEFAULT_IO_TIMEOUT_SECONDS, NotFoundError
from app.files import save_attachments
from app.state import SQLiteStateStore
from app.state.sqlite_store import PickupBusy
from app.worker.activity import WorkerActivityMonitor
from app.worker.notification_triage import NotificationTriage
from app.worker.runtime import build_completion_egress_messages

HEARTBEATS = "chatting.heartbeats.v1"
# Let a burst of messages and attachments reach the same active turn.
FOLLOWUP_LIMIT = 8
LOGGER = logging.getLogger(__name__)


@dataclass
class InboxCollector:
    broker: BBMBQueueAdapter
    store: SQLiteStateStore
    activity_monitor: WorkerActivityMonitor
    pickup_timeout_seconds: int
    workspace_root: Path = field(kw_only=True)
    notification_triage: NotificationTriage | None = None
    capacity: int = 8
    _last_queue: str = field(init=False, default="")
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

    def collect_available(self) -> None:
        """Admit one new item per free slot and collect follow-ups for active turns."""
        if self.store.codex_quota_blocked():
            return
        names = self.broker.list_available_queues("chatting.tasks.")
        if not names:
            return
        running, waiting, blocked = self.store.work_item_slots()
        free = max(0, self.capacity - len(running | waiting))
        # Upgrade drain. The old handler must stop before v2 publishing starts.
        if TASK_QUEUE_NAME in names:
            # Drain the shared FIFO before starting any per-item ingress.
            for _ in range(free):
                if not self.collect_once():
                    break
            return
        # BBMB returns sorted names. Start after the last admission even if
        # that queue disappeared between snapshots.
        start = bisect_right(names, self._last_queue)
        for queue in names[start:] + names[:start]:
            if not queue.startswith(WORK_QUEUE_PREFIX):
                continue
            item = queue.removeprefix(WORK_QUEUE_PREFIX)
            if item in blocked:
                continue
            if item in running:
                self.collect_once(queue, limit=FOLLOWUP_LIMIT)
            elif free and item not in waiting and self.collect_once(queue, limit=1):
                self._last_queue = queue
                free -= 1

    def collect_once(
        self, queue: str = TASK_QUEUE_NAME, *, limit: int | None = None
    ) -> bool:
        if queue == HEARTBEATS:
            # Discovery is a hint. Keep the pickup guard for uncertain replies.
            if queue not in self.broker.list_available_queues(queue):
                return False
        elif self.store.codex_quota_blocked():
            return False
        # Allow for a delayed request and BBMB's one-second expiry scan.
        if not self.store.begin_pickup(
            queue,
            self.capacity if limit is None else limit,
            self.pickup_timeout_seconds + DEFAULT_IO_TIMEOUT_SECONDS + 2,
        ):
            return False
        expires = time.time() + self.pickup_timeout_seconds
        try:
            picked = self.broker.pickup_json(
                queue,
                timeout_seconds=self.pickup_timeout_seconds,
                wait_seconds=0,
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
        if queue.startswith(WORK_QUEUE_PREFIX) and (
            not task_message.work_item_id
            or queue != WORK_QUEUE_PREFIX + task_message.work_item_id
        ):
            self._quarantine(
                queue,
                picked.guid,
                picked.receipt,
                "wrong_work_item",
                json.dumps(picked.payload),
            )
            return True
        # A broker failure here leaves the pickup guard and lease in place, so the
        # task is redelivered in order.
        task_message = save_attachments(task_message, self.broker, self.workspace_root)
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
                self.collect_once(HEARTBEATS)
                self.collect_available()
            except PickupBusy as exc:
                LOGGER.warning("worker_inbox_pickup_busy queue=%s", exc)
            except Exception:  # noqa: BLE001
                LOGGER.exception("worker_inbox_collection_failed")
            self._stop.wait(1.0)


__all__ = ["InboxCollector"]
