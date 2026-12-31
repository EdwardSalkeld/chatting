"""Receipt ownership across a real broker crash and worker recovery."""

import sqlite3
import subprocess
import tempfile
import time
import unittest
from pathlib import Path
from urllib.request import urlopen
from unittest.mock import patch

from app.broker import BBMBQueueAdapter, TASK_QUEUE_NAME, BrokerOperationError
from app.broker.constants import WORK_QUEUE_PREFIX
from app.models import AttachmentRef
from app.state import SQLiteStateStore
from app.worker.activity import WorkerActivityMonitor
from app.worker.inbox import InboxCollector
from tests.e2e.servers import require_bbmb_server, reserve_port, wait_for_port
from tests.test_worker_inbox import _telegram_task


class DurableTasks(unittest.TestCase):
    def test_busy_pickup_retries_next_pass_without_leasing_twice(self):
        binary = require_bbmb_server(self)
        port = reserve_port()
        broker = BBMBQueueAdapter(address=f"127.0.0.1:{port}")
        with tempfile.TemporaryDirectory() as root:
            proc = subprocess.Popen(
                [binary, f"--port={port}", f"--metrics-port={reserve_port()}"], cwd=root
            )
            self.addCleanup(proc.wait)
            self.addCleanup(proc.kill)
            wait_for_port("127.0.0.1", port)
            store = SQLiteStateStore(str(Path(root) / "worker.db"))
            collector = InboxCollector(
                broker,
                store,
                WorkerActivityMonitor(store=store),
                20,
                workspace_root=Path("workspaces"),
            )
            task = _telegram_task(1)
            queue = WORK_QUEUE_PREFIX + task.work_item_id
            broker.publish_json(queue, task.to_dict())
            with (
                sqlite3.connect(store.db_path) as writer,
                patch.object(broker, "pickup_json", wraps=broker.pickup_json) as pickup,
            ):
                writer.execute("BEGIN IMMEDIATE")

                def next_pass(delay):
                    self.assertEqual(delay, 1.0)
                    if writer.in_transaction:
                        pickup.assert_not_called()
                        self.assertIn(queue, broker.list_available_queues(queue))
                        writer.commit()
                    else:
                        collector._stop.set()

                with (
                    patch.object(collector._stop, "wait", side_effect=next_pass),
                    self.assertLogs("app.worker.inbox", level="WARNING") as logs,
                ):
                    collector._run()
                self.assertIn("worker_inbox_pickup_busy", logs.output[0])
                pickup.assert_called_once()
            self.assertEqual(
                store.claim_next_inbox_task().task_message.task_id, task.task_id
            )
            store.finish_inbox_task(parent_task_id=task.task_id)
            with patch.object(broker, "ack", wraps=broker.ack) as ack:
                collector.acknowledge_completed()
                ack.assert_called_once()
            self.assertIsNone(store.claim_next_inbox_task())
            self.assertEqual(store.completed_deliveries(), [])
            self.assertIsNone(broker.pickup_json(queue, timeout_seconds=2))

    def test_quota_restart_and_redelivery(self):
        binary = require_bbmb_server(self)
        port, metrics = reserve_port(), reserve_port()
        broker = BBMBQueueAdapter(address=f"127.0.0.1:{port}")
        with tempfile.TemporaryDirectory() as root:

            def start():
                proc = subprocess.Popen(
                    [binary, f"--port={port}", f"--metrics-port={metrics}"],
                    cwd=root,
                )
                self.addCleanup(proc.wait)
                self.addCleanup(proc.kill)
                wait_for_port("127.0.0.1", port)
                wait_for_port("127.0.0.1", metrics)
                return proc

            def worker():
                store = SQLiteStateStore(str(Path(root) / "worker.db"))
                return InboxCollector(
                    broker,
                    store,
                    WorkerActivityMonitor(store=store),
                    2,
                    workspace_root=Path("workspaces"),
                )

            def available(count):
                with urlopen(f"http://127.0.0.1:{metrics}/metrics", timeout=3) as r:
                    self.assertIn(
                        f'bbmb_queue_messages_available{{queue="{TASK_QUEUE_NAME}"}} {count}\n',
                        r.read().decode(),
                    )

            proc = start()
            collector = worker()
            collector.store.block_codex_quota()
            first, followup, other = (
                _telegram_task(1),
                _telegram_task(2),
                _telegram_task(3, target="chat-b"),
            )
            for task in (first, followup, other, first):
                broker.publish_json(TASK_QUEUE_NAME, task.to_dict())
            for _ in range(10):
                self.assertFalse(collector.collect_once())
            available(4)
            proc.kill()
            proc.wait()
            proc = start()
            collector = worker()
            store = collector.store
            store.record_codex_quota({"ordinary_usage_allowed": True}, 1)
            self.assertFalse(collector.collect_once())
            available(4)
            store.record_codex_quota({"ordinary_usage_allowed": True}, time.time())
            original = broker.pickup_json(TASK_QUEUE_NAME, timeout_seconds=2)
            with patch.object(broker, "pickup_json", return_value=original):
                self.assertTrue(collector.collect_once())
            # Crash after pickup. A stale journal row cannot start an executor.
            proc.kill()
            proc.wait()
            time.sleep(2.1)
            start()
            collector = worker()
            store = collector.store
            self.assertIsNone(store.claim_next_inbox_task())
            for _ in range(4):
                self.assertTrue(collector.collect_once())
            with self.assertRaises(BrokerOperationError):
                broker.ack(TASK_QUEUE_NAME, original.guid, original.receipt)
            self.assertEqual(
                store.claim_next_inbox_task().task_message.task_id, first.task_id
            )
            self.assertEqual(
                [
                    t.task_message.task_id
                    for t in store.claim_conversation_followups(
                        parent_task_id=first.task_id
                    )
                ],
                [followup.task_id],
            )
            self.assertEqual(
                store.claim_next_inbox_task().task_message.task_id, other.task_id
            )
            self.assertIsNone(store.claim_next_inbox_task())
            store.finish_inbox_task(parent_task_id=first.task_id)
            store.finish_inbox_task(parent_task_id=other.task_id)
            self.assertEqual(
                store.claim_next_inbox_task().task_message.task_id, followup.task_id
            )
            store.finish_inbox_task(parent_task_id=followup.task_id)
            # Manager died after completion but before deleting either copy.
            collector = worker()
            deliveries = collector.store.completed_deliveries()
            self.assertEqual(len(deliveries), 4)
            collector.acknowledge_completed()
            self.assertIsNone(broker.pickup_json(TASK_QUEUE_NAME, timeout_seconds=2))
            with self.assertRaises(BrokerOperationError):
                broker.ack(
                    TASK_QUEUE_NAME, deliveries[0]["guid"], deliveries[0]["receipt"]
                )

    def test_work_item_scheduling(self):
        binary = require_bbmb_server(self)
        port = reserve_port()
        broker = BBMBQueueAdapter(address=f"127.0.0.1:{port}")
        with tempfile.TemporaryDirectory() as root:
            proc = subprocess.Popen(
                [binary, f"--port={port}", f"--metrics-port={reserve_port()}"], cwd=root
            )
            self.addCleanup(proc.wait)
            self.addCleanup(proc.kill)
            wait_for_port("127.0.0.1", port)
            store = SQLiteStateStore(str(Path(root) / "worker.db"))
            collector = InboxCollector(
                broker,
                store,
                WorkerActivityMonitor(store=store),
                30,
                capacity=1,
                workspace_root=Path("workspaces"),
            )

            def publish(task):
                broker.publish_json(
                    WORK_QUEUE_PREFIX + task.work_item_id, task.to_dict()
                )
                return task

            first = publish(_telegram_task(1))
            collector.collect_available()
            self.assertEqual(
                store.claim_next_inbox_task().task_message.task_id, first.task_id
            )
            store.park_codex_quota_task(first.task_id)
            with store._transaction() as connection:
                connection.execute(
                    "UPDATE worker_inbox SET lease_owner = NULL WHERE task_id = ?",
                    (first.task_id,),
                )
            # A whole queue of blocked turns must not consume any free slots.
            blocked = [publish(_telegram_task(i)) for i in range(2, 12)]
            b = publish(_telegram_task(12, target="chat-b"))
            c = publish(_telegram_task(13, target="chat-c"))
            with patch.object(broker, "list_available_queues") as discover:
                collector.collect_available()
                discover.assert_not_called()
            store.record_codex_quota({"ordinary_usage_allowed": True}, time.time() + 1)
            # A fresh manager starts at A and must skip it.
            collector = InboxCollector(
                broker,
                store,
                WorkerActivityMonitor(store=store),
                30,
                capacity=1,
                workspace_root=Path("workspaces"),
            )
            with patch.object(
                broker, "pickup_json", wraps=broker.pickup_json
            ) as pickup:
                collector.collect_available()
                self.assertEqual(
                    store.claim_next_inbox_task().task_message.task_id, b.task_id
                )
                collector.collect_available()
                self.assertEqual(pickup.call_count, 1)
            self.assertTrue(
                all(
                    store.get_inbox_task(task_id=t.task_id) is None
                    for t in [*blocked, c]
                )
            )
            file = AttachmentRef(uri="file:///tmp/details.pdf", name="details.pdf")
            follow = publish(_telegram_task(14, target="chat-b", attachment=file))
            another = publish(_telegram_task(16, target="chat-b"))
            collector.collect_available()
            collector.collect_available()
            turns = store.claim_conversation_followups(parent_task_id=b.task_id)
            self.assertEqual(
                [t.task_message.task_id for t in turns],
                [follow.task_id, another.task_id],
            )
            self.assertEqual(turns[0].task_message.envelope.attachments, [file])
            store.mark_inbox_reply_delivered(parent_task_id=b.task_id)
            store.finish_inbox_task(parent_task_id=b.task_id)
            collector.acknowledge_completed()
            # B is busy again, but C gets the next slot by round robin.
            publish(_telegram_task(15, target="chat-b"))
            collector.collect_available()
            self.assertEqual(
                store.claim_next_inbox_task().task_message.task_id, c.task_id
            )
            store.finish_inbox_task(parent_task_id=c.task_id)
            self.assertTrue(store.discard_interrupted_quota_task(first.task_id))
            collector.acknowledge_completed()
            collector.collect_available()
            self.assertEqual(
                store.claim_next_inbox_task().task_message.task_id, blocked[0].task_id
            )
