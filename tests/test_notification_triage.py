import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

from app.models import ReplyChannel
from app.worker.notification_triage import NotificationTriage, from_environment
from app.worker.owner_rules import RulesSnapshot
from tests.test_worker_inbox import _telegram_task


def task(number=1, body="Build queued", *, second=None, author="builder[bot]"):
    message = _telegram_task(number)
    return replace(
        message,
        envelope=replace(
            message.envelope,
            source="webhook",
            actor=author,
            reply_channel=ReplyChannel(
                type="github",
                target="https://github.com/o/r/pull/1",
                metadata={
                    "github_event": "issue_comment",
                    "github_subject": "https://github.com/o/r/pull/1",
                    "action": "edited",
                    "notification_candidate": {
                        "version": 1,
                        "object_id": 10,
                        "author": author,
                        "body": body,
                        "updated_at": f"2026-11-03T10:00:{second if second is not None else number:02d}Z",
                    },
                },
            ),
        ),
    )


def answer(probability):
    return {"answers": {"needs_attention": {"type": "noul", "noul": probability}}}


class NotificationTriageTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = str(Path(temp.name) / "triage.db")
        self.rules = patch(
            "app.worker.notification_triage.load_rules",
            return_value=RulesSnapshot("abc123", "Trusted test rule", ("test",)),
        ).start()
        self.post = patch(
            "app.worker.notification_triage.typesafe.post", return_value=answer(0.1)
        ).start()
        self.addCleanup(patch.stopall)

    def triage(self):
        return NotificationTriage(self.path, repo="repo", key="test-key")

    def test_sequence_restart_and_redelivery_preserve_comparison_and_decision(self):
        triage = self.triage()
        self.post.return_value = answer(0.95)
        self.assertTrue(triage.forward(task(1, "Ready commit abc")))
        self.post.return_value = answer(0.05)
        self.assertFalse(triage.forward(task(2, "Building commit abc")))
        state = self.post.call_args.args[2]["state"]
        self.assertEqual(state["last_forwarded"]["event_id"], task(1).task_id)
        triage = self.triage()
        self.assertFalse(triage.forward(task(3, "Ready commit abc")))
        state = self.post.call_args.args[2]["state"]
        self.assertEqual(state["previous"]["event_id"], task(2).task_id)
        self.assertEqual(state["last_forwarded"]["event_id"], task(1).task_id)
        calls = self.post.call_count
        self.assertFalse(triage.forward(task(3, "Ready commit abc")))
        self.assertEqual(self.post.call_count, calls)
        self.post.return_value = answer(0.9)
        self.assertTrue(triage.forward(task(4, "Failed commit def")))
        self.assertTrue(triage.forward(task(5, "Recovered commit def")))

    def test_uncertainty_invalid_answers_and_transport_failure_forward(self):
        triage = self.triage()
        for number, response in enumerate(
            (answer(0.31), answer(0.7), answer(True), answer(2), {}),
            start=1,
        ):
            self.post.return_value = response
            self.assertTrue(triage.forward(task(number)))
        self.post.side_effect = TimeoutError()
        self.assertTrue(triage.forward(task(8)))
        self.rules.side_effect = RuntimeError("fetch failed")
        self.assertTrue(triage.forward(task(9)))

    def test_out_of_order_event_does_not_replace_newer_context(self):
        triage = self.triage()
        self.assertFalse(triage.forward(task(5)))
        calls = self.post.call_count
        self.assertTrue(triage.forward(task(2)))
        self.assertEqual(self.post.call_count, calls)
        self.assertFalse(triage.forward(task(6)))
        self.assertEqual(
            self.post.call_args.args[2]["state"]["previous"]["event_id"],
            task(5).task_id,
        )

    def test_non_candidates_and_incomplete_data_never_call_provider(self):
        triage = self.triage()
        self.assertTrue(triage.forward(_telegram_task(1)))
        for field, value in (
            ("updated_at", ""),
            ("body", "x" * 48001),
            ("object_id", True),
            ("author", "human"),
        ):
            message = task()
            message.envelope.reply_channel.metadata["notification_candidate"][field] = (
                value
            )
            self.assertTrue(triage.forward(message))
        self.post.assert_not_called()

    def test_missing_configuration_is_safe(self):
        with patch.dict("os.environ", {}, clear=True):
            self.assertIsNone(from_environment(self.path))
        with patch.dict(
            "os.environ", {"CHATTING_NOTIFICATION_RULES_REPO": "repo"}, clear=True
        ):
            self.assertIsNone(from_environment(self.path))

    def test_slow_triage_does_not_block_unrelated_intake(self):
        from threading import Event, Thread
        from unittest.mock import Mock
        from app.broker import PickedMessage
        from app.state import SQLiteStateStore
        from app.worker.activity import WorkerActivityMonitor
        from app.worker.inbox import InboxCollector

        entered, release = Event(), Event()

        def slow_forward(_task):
            entered.set()
            self.assertTrue(release.wait(3))
            return True

        first = task()
        unrelated = _telegram_task(2, target="another-chat")
        broker = Mock()
        broker.pickup_json.side_effect = [
            PickedMessage(receipt="receipt-1", guid="1", payload=first.to_dict()),
            PickedMessage(receipt="receipt-1", guid="2", payload=unrelated.to_dict()),
        ]
        store = SQLiteStateStore(self.path + ".worker")
        triage = Mock()
        triage.forward.side_effect = slow_forward
        collector = InboxCollector(
            broker,
            store,
            WorkerActivityMonitor(store=store),
            1,
            triage,
            workspace_root=Path("workspaces"),
        )
        self.assertTrue(collector.collect_once())
        thread = Thread(target=collector.triage_once)
        thread.start()
        try:
            self.assertTrue(entered.wait(3))
            self.assertTrue(collector.collect_once())
            claimed = store.claim_next_inbox_task()
            self.assertEqual(claimed.task_message.task_id, unrelated.task_id)
            broker.ack.assert_not_called()
        finally:
            release.set()
            thread.join(3)
        self.assertFalse(thread.is_alive())

    def test_staged_triage_survives_collector_restart(self):
        from unittest.mock import Mock
        from app.broker import PickedMessage
        from app.state import SQLiteStateStore
        from app.worker.activity import WorkerActivityMonitor
        from app.worker.inbox import InboxCollector

        broker = Mock()
        broker.pickup_json.return_value = PickedMessage(
            receipt="receipt-1", guid="1", payload=task().to_dict()
        )
        store = SQLiteStateStore(self.path + ".worker")
        collector = InboxCollector(
            broker,
            store,
            WorkerActivityMonitor(store=store),
            1,
            self.triage(),
            workspace_root=Path("workspaces"),
        )
        self.assertTrue(collector.collect_once())
        restarted = InboxCollector(
            broker,
            store,
            WorkerActivityMonitor(store=store),
            1,
            self.triage(),
            workspace_root=Path("workspaces"),
        )
        self.assertTrue(restarted.triage_once())
        self.assertEqual(len(store.list_replayable_egress_outbox_events()), 1)
        self.assertFalse(restarted.triage_once())

    def test_earlier_triage_blocks_later_same_item(self):
        from unittest.mock import Mock
        from app.broker import PickedMessage
        from app.state import SQLiteStateStore
        from app.worker.activity import WorkerActivityMonitor
        from app.worker.inbox import InboxCollector

        first, later = task(), _telegram_task(2)
        broker = Mock()
        broker.pickup_json.side_effect = [
            PickedMessage(receipt="receipt-1", guid="1", payload=first.to_dict()),
            PickedMessage(receipt="receipt-1", guid="2", payload=later.to_dict()),
        ]
        store = SQLiteStateStore(self.path + ".worker")
        triage = Mock()
        triage.forward.return_value = True
        collector = InboxCollector(
            broker,
            store,
            WorkerActivityMonitor(store=store),
            1,
            triage,
            workspace_root=Path("workspaces"),
        )
        collector.collect_once()
        collector.collect_once()
        self.assertIsNone(store.claim_next_inbox_task())
        collector.triage_once()
        self.assertEqual(
            store.claim_next_inbox_task().task_message.task_id, first.task_id
        )

    def test_triage_backlog_forwards_if_triage_is_disabled_on_restart(self):
        from unittest.mock import Mock
        from app.broker import PickedMessage
        from app.state import SQLiteStateStore
        from app.worker.activity import WorkerActivityMonitor
        from app.worker.inbox import InboxCollector

        broker = Mock()
        broker.pickup_json.return_value = PickedMessage(
            receipt="receipt-1", guid="1", payload=task().to_dict()
        )
        store = SQLiteStateStore(self.path + ".worker")
        collector = InboxCollector(
            broker,
            store,
            WorkerActivityMonitor(store=store),
            1,
            self.triage(),
            workspace_root=Path("workspaces"),
        )
        self.assertTrue(collector.collect_once())
        restarted = InboxCollector(
            broker,
            store,
            WorkerActivityMonitor(store=store),
            1,
            None,
            workspace_root=Path("workspaces"),
        )
        self.assertTrue(restarted.triage_once())
        self.assertIsNotNone(store.claim_next_inbox_task())

    def test_suppression_rolls_back_if_completion_cannot_be_queued(self):
        import sqlite3
        from unittest.mock import Mock
        from app.broker import PickedMessage
        from app.state import SQLiteStateStore
        from app.worker.activity import WorkerActivityMonitor
        from app.worker.inbox import InboxCollector

        db_path = self.path + ".worker"
        broker = Mock()
        broker.pickup_json.return_value = PickedMessage(
            receipt="receipt-1", guid="1", payload=task().to_dict()
        )
        store = SQLiteStateStore(db_path)
        collector = InboxCollector(
            broker,
            store,
            WorkerActivityMonitor(store=store),
            1,
            self.triage(),
            workspace_root=Path("workspaces"),
        )
        collector.collect_once()
        with sqlite3.connect(db_path) as connection:
            connection.execute(
                "CREATE TRIGGER fail_outbox BEFORE INSERT ON egress_outbox BEGIN SELECT RAISE(ABORT, 'injected'); END"
            )
        with self.assertRaises(sqlite3.IntegrityError):
            collector.triage_once()
        self.assertEqual(
            store.get_inbox_task(task_id=task().task_id).state, "triage_pending"
        )
        with sqlite3.connect(db_path) as connection:
            connection.execute("DROP TRIGGER fail_outbox")
        self.assertTrue(collector.triage_once())
        self.assertEqual(len(store.list_replayable_egress_outbox_events()), 1)

    def test_failed_ack_reuses_suppression_without_an_executor_task(self):
        from app.broker import PickedMessage
        from app.state import SQLiteStateStore
        from app.worker.activity import WorkerActivityMonitor
        from app.worker.inbox import InboxCollector
        from unittest.mock import Mock

        broker = Mock()
        payload = task().to_dict()
        broker.pickup_json.side_effect = [
            PickedMessage(receipt=receipt, guid="guid", payload=payload)
            for receipt in ("first", "second")
        ]
        broker.ack.side_effect = [OSError("lost ack"), None]
        store = SQLiteStateStore(self.path + ".worker")
        collector = InboxCollector(
            broker,
            store,
            WorkerActivityMonitor(store=store),
            1,
            self.triage(),
            workspace_root=Path("workspaces"),
        )
        self.assertTrue(collector.collect_once())
        self.assertTrue(collector.triage_once())
        collector.acknowledge_completed()
        self.assertTrue(collector.collect_once())
        collector.acknowledge_completed()
        self.assertEqual(
            [c.args[-1] for c in broker.ack.call_args_list], ["first", "second"]
        )
        self.assertFalse(collector.triage_once())
        self.assertIsNone(store.claim_next_inbox_task())
        self.assertEqual(self.post.call_count, 1)
        self.assertEqual(len(store.list_replayable_egress_outbox_events()), 1)

    def test_enforced_suppression_closes_the_task_on_the_handler(self):
        from app.broker import PickedMessage
        from app.state import SQLiteStateStore
        from app.worker.activity import WorkerActivityMonitor
        from app.worker.inbox import InboxCollector
        from app.worker.main import _replay_egress_outbox
        from unittest.mock import Mock

        suppressed = task()
        broker = Mock()
        broker.pickup_json.return_value = PickedMessage(
            receipt="receipt-1", guid="guid", payload=suppressed.to_dict()
        )
        store = SQLiteStateStore(self.path + ".worker")
        monitor = WorkerActivityMonitor(store=store)
        collector = InboxCollector(
            broker, store, monitor, 1, self.triage(), workspace_root=Path("workspaces")
        )
        self.assertTrue(collector.collect_once())
        self.assertTrue(collector.triage_once())
        self.assertIsNone(store.claim_next_inbox_task())

        with patch(
            "app.worker.main.submit_egress",
            return_value=(200, {"status": "completed"}),
        ) as submit:
            _replay_egress_outbox(
                store=store,
                handler_egress_url="http://handler.invalid/egress",
                activity_monitor=monitor,
            )
        submitted = [call.args[1] for call in submit.call_args_list]
        self.assertEqual(
            [
                (p["task_id"], p["envelope_id"], p["event_kind"], p["sequence"])
                for p in submitted
            ],
            [
                (
                    suppressed.task_id,
                    suppressed.envelope.id,
                    "completion",
                    0,
                )
            ],
        )
        self.assertEqual(store.list_replayable_egress_outbox_events(), [])
