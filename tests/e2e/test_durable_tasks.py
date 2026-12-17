"""Receipt ownership across a real broker crash and worker recovery."""

import subprocess
import tempfile
import time
import unittest
from pathlib import Path
from urllib.request import urlopen
from unittest.mock import patch

from app.broker import BBMBQueueAdapter, TASK_QUEUE_NAME, BrokerOperationError
from app.state import SQLiteStateStore
from app.worker.activity import WorkerActivityMonitor
from app.worker.inbox import InboxCollector
from tests.e2e.servers import require_bbmb_server, reserve_port, wait_for_port
from tests.test_worker_inbox import _telegram_task


class DurableTasks(unittest.TestCase):
    def test_quota_restart_and_redelivery(self):
        binary = require_bbmb_server(self)
        port, metrics = reserve_port(), reserve_port()
        broker = BBMBQueueAdapter(address=f"127.0.0.1:{port}")
        with tempfile.TemporaryDirectory() as root:

            def start():
                proc = subprocess.Popen(
                    [binary, f"--port={port}", f"--metrics-port={metrics}", "--sync"],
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
                    broker, store, WorkerActivityMonitor(store=store), 2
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
