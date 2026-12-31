import sqlite3
import tempfile
import time
import unittest
from unittest.mock import Mock, patch
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from threading import Event

from app.broker import InvalidPickedPayload, PickedMessage, TaskQueueMessage
from app.broker.local_bbmb_client import DEFAULT_IO_TIMEOUT_SECONDS
from app.models import AttachmentRef, ReplyChannel, TaskEnvelope
from app.state import SQLiteStateStore
from app.worker.activity import WorkerActivityMonitor
from app.worker.inbox import HEARTBEATS, InboxCollector


def _telegram_task(
    number: int,
    *,
    target: str = "chat-a",
    content: str | None = None,
    attachment: AttachmentRef | None = None,
    thread_id: int | None = None,
    reply_to_message_id: int | None = None,
) -> TaskQueueMessage:
    metadata: dict[str, object] = {"message_id": 100 + number}
    if thread_id is not None:
        metadata["message_thread_id"] = thread_id
    if reply_to_message_id is not None:
        metadata["reply_to_message_id"] = reply_to_message_id
    envelope = TaskEnvelope(
        id=f"telegram:{number}",
        source="im",
        received_at=datetime(2026, 8, 16, 10, 0, tzinfo=timezone.utc)
        + timedelta(seconds=number),
        actor="8605042448:edsalkeld",
        content=content or f"message {number}",
        attachments=[] if attachment is None else [attachment],
        context_refs=[],
        reply_channel=ReplyChannel(type="telegram", target=target, metadata=metadata),
        dedupe_key=f"telegram:{number}",
    )
    return replace(
        TaskQueueMessage.from_envelope(envelope, trace_id=f"trace:telegram:{number}"),
        work_item_id="item_"
        + target.replace("-", "_")
        + (f"_topic_{thread_id}" if thread_id is not None else ""),
    )


class WorkerInboxTests(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.db_path = str(Path(tmp.name) / "worker.db")
        self.store = SQLiteStateStore(self.db_path)

    def test_idle_heartbeat_skips_locked_writer_then_collects_during_quota_pause(self):
        self.store.block_codex_quota()
        broker = Mock()
        broker.list_available_queues.side_effect = [
            [HEARTBEATS + ".other"],
            [HEARTBEATS],
        ]
        collector = InboxCollector(
            broker,
            self.store,
            WorkerActivityMonitor(store=self.store),
            20,
            workspace_root=Path("workspaces"),
        )
        with sqlite3.connect(self.db_path) as writer:
            writer.execute("BEGIN IMMEDIATE")
            self.assertFalse(collector.collect_once(HEARTBEATS))
        broker.pickup_json.assert_not_called()

        envelope = replace(
            _telegram_task(1).envelope,
            source="internal",
            reply_channel=ReplyChannel(type="internal", target="heartbeat"),
            content="internal heartbeat ping",
        )
        task = TaskQueueMessage.from_envelope(envelope, trace_id="trace:heartbeat")
        broker.pickup_json.return_value = PickedMessage(
            guid="ping", receipt="r", payload=task.to_dict()
        )
        self.assertTrue(collector.collect_once(HEARTBEATS))
        broker.pickup_json.assert_called_once_with(
            HEARTBEATS, timeout_seconds=20, wait_seconds=0
        )
        self.assertEqual(
            self.store.claim_next_inbox_task().task_message.task_id, task.task_id
        )

    def test_stale_heartbeat_availability_releases_guard_but_timeout_preserves_it(self):
        broker = Mock()
        broker.list_available_queues.return_value = [HEARTBEATS]
        broker.pickup_json.side_effect = [None, TimeoutError()]
        collector = InboxCollector(
            broker,
            self.store,
            WorkerActivityMonitor(store=self.store),
            20,
            workspace_root=Path("workspaces"),
        )
        self.assertFalse(collector.collect_once(HEARTBEATS))
        with self.assertRaises(TimeoutError):
            collector.collect_once(HEARTBEATS)
        self.assertFalse(collector.collect_once(HEARTBEATS))
        self.assertEqual(broker.pickup_json.call_count, 2)

    def test_short_writer_wait_preserves_guard_and_delivery_deadlines(self):
        task = _telegram_task(1)
        broker = Mock()
        collector = InboxCollector(
            broker,
            self.store,
            WorkerActivityMonitor(store=self.store),
            20,
            workspace_root=Path("workspaces"),
        )
        attempting = Event()
        connect = self.store._connect

        def traced():
            db = connect()
            db.set_trace_callback(
                lambda sql: attempting.set() if sql == "BEGIN IMMEDIATE" else None
            )
            return db

        def pickup(*args, **kwargs):
            with sqlite3.connect(self.db_path) as db:
                until = db.execute("SELECT until_time FROM pickup_guard").fetchone()[0]
            self.assertGreaterEqual(
                until, released + 20 + DEFAULT_IO_TIMEOUT_SECONDS + 2
            )
            return PickedMessage(guid="one", receipt="r", payload=task.to_dict())

        broker.pickup_json.side_effect = pickup
        with (
            ThreadPoolExecutor(max_workers=1) as pool,
            sqlite3.connect(self.db_path) as writer,
            patch.object(self.store, "_connect", traced),
        ):
            writer.execute("BEGIN IMMEDIATE")
            result = pool.submit(collector.collect_once)
            self.assertTrue(attempting.wait(2))
            with self.assertRaises(TimeoutError):
                result.result(timeout=0.05)
            broker.pickup_json.assert_not_called()
            released = time.time()
            writer.commit()
            self.assertTrue(result.result(timeout=2))
            (expires,) = writer.execute(
                "SELECT expires FROM task_deliveries"
            ).fetchone()
            self.assertGreaterEqual(expires, released + 20)
        broker.pickup_json.assert_called_once()

    def test_uncertain_pickup_blocks_overtaking_even_after_restart(self):
        broker = Mock()
        broker.pickup_json.side_effect = TimeoutError()

        def collector():
            store = SQLiteStateStore(self.db_path)
            return InboxCollector(
                broker,
                store,
                WorkerActivityMonitor(store=store),
                20,
                workspace_root=Path("workspaces"),
            )

        with self.assertRaises(TimeoutError):
            collector().collect_once()
        self.assertFalse(collector().collect_once())
        broker.pickup_json.assert_called_once()

    def test_legacy_staged_work_precedes_new_leases_and_abandoned_work_runs_again(
        self,
    ):
        first, second = _telegram_task(1), _telegram_task(2)
        self.store.stage_inbox_task(first, broker_guid="previously-acked")
        broker = Mock()
        broker.pickup_json.return_value = PickedMessage(
            guid="new", receipt="r", payload=second.to_dict()
        )
        collector = InboxCollector(
            broker,
            self.store,
            WorkerActivityMonitor(store=self.store),
            20,
            capacity=1,
            workspace_root=Path("workspaces"),
        )
        self.assertTrue(collector.collect_once())
        self.assertFalse(collector.collect_once())
        broker.pickup_json.assert_called_once()
        self.assertEqual(
            self.store.claim_next_inbox_task().task_message.task_id, first.task_id
        )
        self.store.recover_inbox_tasks()
        self.assertEqual(
            self.store.claim_next_inbox_task().task_message.task_id, first.task_id
        )
        self.store.finish_inbox_task(parent_task_id=first.task_id)
        self.assertEqual(
            self.store.claim_next_inbox_task().task_message.task_id, second.task_id
        )
        self.store.recover_inbox_tasks()
        self.assertEqual(self.store.interrupted_quota_tasks(), [])
        collector.acknowledge_completed()
        broker.ack.assert_not_called()

    def test_reader_does_not_block_supervisor_claim_commit(self) -> None:
        store, db_path = self.store, self.db_path
        task = _telegram_task(1)
        store.stage_inbox_task(task)
        with sqlite3.connect(db_path) as reader:
            reader.execute("BEGIN")
            self.assertEqual(
                reader.execute(
                    "SELECT state FROM worker_inbox WHERE task_id = ?",
                    (task.task_id,),
                ).fetchone()[0],
                "pending",
            )
            claimed = store.claim_next_inbox_task()
            self.assertIsNotNone(claimed)
            self.assertEqual(
                reader.execute(
                    "SELECT state FROM worker_inbox WHERE task_id = ?",
                    (task.task_id,),
                ).fetchone()[0],
                "pending",
            )
        self.assertEqual(store.get_inbox_task(task_id=task.task_id).state, "active")

    def test_parallel_claims_skip_busy_item_and_keep_its_order(self) -> None:
        store = self.store
        first = _telegram_task(1, target="chat-a")
        followup = _telegram_task(2, target="chat-a")
        other = _telegram_task(3, target="chat-b")
        for task in (first, followup, other):
            store.stage_inbox_task(task)

        claimed_first = store.claim_next_inbox_task()
        claimed_other = store.claim_next_inbox_task()
        assert claimed_first is not None and claimed_other is not None
        self.assertEqual(claimed_first.task_message.task_id, first.task_id)
        self.assertEqual(claimed_other.task_message.task_id, other.task_id)
        self.assertIsNone(store.claim_next_inbox_task())
        summary = store.inbox_queue_summary()
        self.assertEqual((summary["queued"], summary["running"]), (1, 2))
        with sqlite3.connect(store.db_path) as connection:
            staged_at, work_item_id = connection.execute(
                "SELECT staged_at, work_item_id FROM worker_inbox WHERE task_id = ?",
                (followup.task_id,),
            ).fetchone()
        self.assertEqual(summary["oldest_queued_at"], staged_at)
        overview = {row["work_item_id"]: row for row in store.list_work_item_overview()}
        if work_item_id in overview:
            self.assertEqual(overview[work_item_id]["oldest_queued_at"], staged_at)

        store.finish_inbox_task(parent_task_id=first.task_id)
        claimed_followup = store.claim_next_inbox_task()
        assert claimed_followup is not None
        self.assertEqual(claimed_followup.task_message.task_id, followup.task_id)

    def test_idle_claim_skips_competing_writer_and_sees_next_task(self) -> None:
        with sqlite3.connect(self.db_path) as writer:
            writer.execute("BEGIN IMMEDIATE")
            self.assertIsNone(self.store.claim_next_inbox_task())

        task = _telegram_task(1)
        self.store.stage_inbox_task(task)
        claimed = self.store.claim_next_inbox_task()
        assert claimed is not None
        self.assertEqual(claimed.task_message.task_id, task.task_id)

        with sqlite3.connect(self.db_path) as writer:
            writer.execute("BEGIN IMMEDIATE")
            self.assertIsNone(self.store.claim_next_inbox_task())

    def test_simultaneous_claims_do_not_take_same_work_item(self) -> None:
        store = self.store
        first = _telegram_task(1)
        second = _telegram_task(2)
        store.stage_inbox_task(first)
        store.stage_inbox_task(second)
        with ThreadPoolExecutor(max_workers=2) as pool:
            claims = list(pool.map(lambda _: store.claim_next_inbox_task(), range(2)))
        self.assertEqual(
            [claim.task_message.task_id for claim in claims if claim is not None],
            [first.task_id],
        )

    def test_staging_records_inbound_turn_and_reply_anchor(self) -> None:
        store = self.store
        anchor = _telegram_task(1, content="The old subject")
        reply = _telegram_task(2, content="Continue this", reply_to_message_id=101)
        store.stage_inbox_task(anchor)
        store.stage_inbox_task(reply)

        turns = store.list_telegram_history_around(
            target="chat-a", message_id=101, before=0, after=4
        )

        self.assertEqual([turn.message_id for turn in turns], [101, 102])
        self.assertEqual(turns[0].content, "The old subject")
        self.assertEqual(turns[1].content, "Continue this")
        self.assertEqual(turns[1].reply_to_message_id, 101)
        self.assertEqual(turns[1].sender, "8605042448:edsalkeld")

    def test_records_outbound_turn_using_telegram_message_id(self) -> None:
        store = self.store
        inbound = _telegram_task(1)
        store.stage_inbox_task(inbound)
        store.record_telegram_outbound(
            target="chat-a",
            message_id=102,
            content="A reply",
            attachment=None,
            task_id=inbound.task_id,
            event_id="evt:reply:1",
            occurred_at=datetime(2026, 8, 16, 10, 1, 2, tzinfo=timezone.utc),
        )

        turns = store.list_telegram_history_around(
            target="chat-a", message_id=102, before=2, after=0
        )

        self.assertEqual([turn.role for turn in turns], ["user", "assistant"])
        self.assertEqual(turns[-1].content, "A reply")
        self.assertEqual(turns[-1].event_id, "evt:reply:1")

    def test_email_routed_to_a_chat_joins_that_chat_conversation(self) -> None:
        # The handler routes a PR notification to the work item that opened the
        # PR by giving it that item's ID. Transport addresses alone do not
        # select a session.
        store = self.store
        chat = _telegram_task(1, thread_id=7)
        notification = TaskQueueMessage.from_envelope(
            TaskEnvelope(
                id="email:50",
                source="email",
                received_at=datetime(2026, 8, 16, 11, 0, tzinfo=timezone.utc),
                actor="notifications@github.com",
                content="Subject: Re: [o/r] Fix it (PR #9)",
                attachments=[],
                context_refs=[],
                reply_channel=chat.envelope.reply_channel,
                dedupe_key="email:50",
            ),
            trace_id="trace:email:50",
        )
        store.stage_inbox_task(chat)
        store.stage_inbox_task(replace(notification, work_item_id=chat.work_item_id))

        chat_task = store.get_inbox_task(task_id=chat.task_id)
        routed_task = store.get_inbox_task(task_id=notification.task_id)
        assert chat_task is not None and routed_task is not None
        self.assertEqual(routed_task.conversation_id, chat_task.conversation_id)

    def test_history_stays_within_chat_topic_and_excludes_current_turn(self) -> None:
        store = self.store
        for task in (
            _telegram_task(1, content="original plan", thread_id=7),
            _telegram_task(2, content="other topic plan", thread_id=8),
            _telegram_task(
                3, content="another chat plan", target="chat-b", thread_id=7
            ),
            _telegram_task(4, content="do the original plan", thread_id=7),
        ):
            store.stage_inbox_task(task)
        recent = store.list_recent_telegram_history(
            target="chat-a", topic_id=7, before_message_id=104
        )
        self.assertEqual([turn.message_id for turn in recent], [101])
        hits = store.search_telegram_history(
            target="chat-a", topic_id=7, query="original plan"
        )
        self.assertEqual([turn.message_id for turn in hits], [104, 101])
        self.assertEqual(
            store.list_telegram_history_around(
                target="chat-a", topic_id=8, message_id=101
            ),
            [],
        )

    def test_collector_waits_for_completion_before_acknowledging_broker(self) -> None:
        class RecordingBroker:
            def __init__(self, store: SQLiteStateStore, task: TaskQueueMessage) -> None:
                self.store = store
                self.task = task
                self.acks: list[tuple[str, str, str]] = []

            def pickup_json(self, queue_name, *, timeout_seconds, wait_seconds):
                del queue_name, timeout_seconds, wait_seconds
                return PickedMessage(
                    receipt="receipt-1", guid="guid-1", payload=self.task.to_dict()
                )

            def ack(self, queue_name, guid, receipt):
                # The durable row must exist before transport ownership ends.
                self.assert_staged()
                self.acks.append((queue_name, guid, receipt))

            def assert_staged(self):
                assert self.store.get_inbox_task(task_id=self.task.task_id) is not None

        store = self.store
        task = _telegram_task(1)
        broker = RecordingBroker(store, task)
        collector = InboxCollector(
            broker=broker,  # type: ignore[arg-type]
            store=store,
            activity_monitor=WorkerActivityMonitor(store=store),
            pickup_timeout_seconds=20,
            workspace_root=Path("workspaces"),
        )

        self.assertTrue(collector.collect_once())
        collector.acknowledge_completed()
        self.assertEqual(broker.acks, [])
        self.assertIsNotNone(store.claim_next_inbox_task())
        store.finish_inbox_task(parent_task_id=task.task_id)
        collector.acknowledge_completed()
        self.assertEqual(broker.acks, [("chatting.tasks.v1", "guid-1", "receipt-1")])

    def test_invalid_broker_payload_is_quarantined_before_ack_and_deduplicated(self):
        class InvalidBroker:
            def __init__(self):
                self.acks = []

            def pickup_json(self, *_args, **_kwargs):
                raise InvalidPickedPayload(
                    "bad-guid",
                    f"receipt-{len(self.acks) + 1}",
                    "{broken",
                    "invalid_json",
                )

            def ack(self, queue, guid, receipt):
                with sqlite3.connect(store.db_path) as db:
                    assert db.execute(
                        "SELECT content FROM invalid_broker_tasks WHERE guid=?", (guid,)
                    ).fetchone() == ("{broken",)
                self.acks.append((queue, guid, receipt))

        store = self.store
        broker = InvalidBroker()
        collector = InboxCollector(
            broker=broker,
            store=store,
            activity_monitor=WorkerActivityMonitor(store=store),
            pickup_timeout_seconds=20,
            workspace_root=Path("workspaces"),
        )
        self.assertTrue(collector.collect_once())
        self.assertTrue(collector.collect_once())
        with sqlite3.connect(store.db_path) as db:
            self.assertEqual(
                db.execute("SELECT count(*) FROM invalid_broker_tasks").fetchone()[0], 1
            )
        self.assertEqual([ack[2] for ack in broker.acks], ["receipt-1", "receipt-2"])

    def test_schema_invalid_task_is_quarantined(self):
        class InvalidBroker:
            def pickup_json(self, *_args, **_kwargs):
                return PickedMessage(
                    receipt="receipt-1", guid="bad-shape", payload={"wrong": True}
                )

            def ack(self, _queue, guid, receipt):
                self.acked = guid, receipt

        broker = InvalidBroker()
        collector = InboxCollector(
            broker=broker,
            store=self.store,
            activity_monitor=WorkerActivityMonitor(store=self.store),
            pickup_timeout_seconds=20,
            workspace_root=Path("workspaces"),
        )
        self.assertTrue(collector.collect_once())
        self.assertEqual(broker.acked, ("bad-shape", "receipt-1"))
        with sqlite3.connect(self.store.db_path) as db:
            self.assertEqual(
                db.execute(
                    "SELECT reason FROM invalid_broker_tasks WHERE guid='bad-shape'"
                ).fetchone(),
                ("invalid_task",),
            )

    def test_quarantine_failure_keeps_broker_message_unacked(self):
        class InvalidBroker:
            acked = False

            def pickup_json(self, *_args, **_kwargs):
                raise InvalidPickedPayload(
                    "bad-guid", "receipt-1", "{}", "object_required"
                )

            def ack(self, *_args):
                self.acked = True

        broker = InvalidBroker()
        collector = InboxCollector(
            broker=broker,
            store=self.store,
            activity_monitor=WorkerActivityMonitor(store=self.store),
            pickup_timeout_seconds=20,
            workspace_root=Path("workspaces"),
        )
        with patch.object(
            self.store,
            "quarantine_invalid_task",
            side_effect=sqlite3.OperationalError("disk full"),
        ):
            with self.assertRaises(sqlite3.OperationalError):
                collector.collect_once()
        self.assertFalse(broker.acked)

    def test_claims_only_newer_turns_from_the_same_opaque_conversation(self) -> None:
        store = self.store
        parent = _telegram_task(1)
        followup_one = _telegram_task(2)
        other_chat = _telegram_task(3, target="chat-b")
        followup_two = _telegram_task(4)
        for task in (parent, followup_one, other_chat, followup_two):
            self.assertTrue(store.stage_inbox_task(task))

        active = store.claim_next_inbox_task()
        assert active is not None
        self.assertEqual(active.conversation_id, parent.work_item_id)

        claimed = store.claim_conversation_followups(parent_task_id=parent.task_id)

        self.assertEqual(
            [item.task_message.task_id for item in claimed],
            [followup_one.task_id, followup_two.task_id],
        )
        self.assertTrue(
            store.has_unresolved_attached_followups(parent_task_id=parent.task_id)
        )
        self.assertEqual(
            store.get_inbox_task(task_id=other_chat.task_id).state,
            "pending",
        )

    def test_expired_followup_cannot_be_overtaken(self):
        parent, first, second = [_telegram_task(n) for n in (1, 2, 3)]
        self.store.stage_inbox_task(parent)
        self.store.claim_next_inbox_task()
        self.store.stage_inbox_task(
            first, broker_guid="first", delivery=("queue", "old", 0)
        )
        self.store.stage_inbox_task(
            second, broker_guid="second", delivery=("queue", "live", 10**12)
        )
        self.assertEqual(
            self.store.claim_conversation_followups(parent_task_id=parent.task_id), []
        )
        self.store.stage_inbox_task(
            first, broker_guid="first", delivery=("queue", "new", 10**12)
        )
        turns = self.store.claim_conversation_followups(parent_task_id=parent.task_id)
        self.assertEqual(
            [turn.task_message.task_id for turn in turns],
            [first.task_id, second.task_id],
        )

    def test_commands_stop_followup_claiming_without_overtaking(self) -> None:
        for command in ("/executor app-server", "/usage@MyBot"):
            with self.subTest(command=command), tempfile.TemporaryDirectory() as tmpdir:
                store = SQLiteStateStore(str(Path(tmpdir) / "worker.db"))
                parent = _telegram_task(1)
                before = _telegram_task(2, content="before")
                barrier = _telegram_task(3, content=command)
                after = _telegram_task(4, content="after")
                for task in (parent, before, barrier, after):
                    self.assertTrue(store.stage_inbox_task(task))
                store.claim_next_inbox_task()
                claimed = store.claim_conversation_followups(
                    parent_task_id=parent.task_id
                )
                self.assertEqual(
                    [item.task_message.task_id for item in claimed], [before.task_id]
                )
                self.assertEqual(
                    store.get_inbox_task(task_id=barrier.task_id).state, "pending"
                )
                self.assertEqual(
                    store.get_inbox_task(task_id=after.task_id).state, "pending"
                )

    def test_early_reaction_does_not_close_the_peek_window(self) -> None:
        store = self.store
        parent = _telegram_task(1)
        store.stage_inbox_task(parent)
        store.claim_next_inbox_task()

        store.mark_inbox_reply_delivered(parent_task_id=parent.task_id)

        self.assertEqual(store.get_inbox_task(task_id=parent.task_id).state, "active")
        followup = _telegram_task(2)
        store.stage_inbox_task(followup)
        claimed = store.claim_conversation_followups(parent_task_id=parent.task_id)
        self.assertEqual(
            [item.task_message.task_id for item in claimed], [followup.task_id]
        )

    def test_followups_claimed_through_child_attach_to_root(self) -> None:
        parent, child, later = (_telegram_task(n) for n in (1, 2, 3))
        for task in (parent, child):
            self.store.stage_inbox_task(task)
        self.store.claim_next_inbox_task()
        self.store.claim_conversation_followups(parent_task_id=parent.task_id)
        self.store.stage_inbox_task(later)
        claimed = self.store.claim_conversation_followups(parent_task_id=child.task_id)
        self.assertEqual(
            [item.task_message.task_id for item in claimed], [later.task_id]
        )
        self.assertEqual(claimed[0].parent_task_id, parent.task_id)
        self.store.mark_inbox_reply_delivered(parent_task_id=child.task_id)
        self.assertEqual(
            self.store.get_inbox_task(task_id=later.task_id).state, "closing"
        )
        self.assertEqual(
            len(self.store.finish_inbox_task(parent_task_id=parent.task_id)), 2
        )

    def test_recovery_releases_followup_attached_after_progress_reply(self) -> None:
        parent, followup = (_telegram_task(n) for n in (1, 2))
        self.store.stage_inbox_task(parent)
        self.store.claim_next_inbox_task()
        self.store.mark_inbox_reply_delivered(parent_task_id=parent.task_id)
        self.store.stage_inbox_task(followup)
        self.store.claim_conversation_followups(parent_task_id=parent.task_id)
        self.store.recover_inbox_tasks()
        self.assertEqual(
            self.store.get_inbox_task(task_id=parent.task_id).state, "closing"
        )
        self.assertEqual(
            self.store.get_inbox_task(task_id=followup.task_id).state, "pending"
        )
        self.assertEqual(
            self.store.finish_inbox_task(parent_task_id=parent.task_id), []
        )
        self.assertEqual(
            self.store.get_inbox_task(task_id=followup.task_id).state, "pending"
        )

    def test_pending_task_with_a_delivered_reply_closes_without_execution(self) -> None:
        """A direct reply must not leave an unclaimed task available to replay."""
        store = self.store
        task = _telegram_task(1)
        store.stage_inbox_task(task)

        self.assertTrue(store.mark_inbox_reply_delivered(parent_task_id=task.task_id))

        pending = store.get_inbox_task(task_id=task.task_id)
        assert pending is not None
        self.assertEqual(pending.state, "closing")

        recovered = store.claim_next_inbox_task()
        assert recovered is not None
        self.assertEqual(recovered.task_message.task_id, task.task_id)
        self.assertEqual(recovered.state, "closing")

    def test_standalone_document_survives_claim_and_bundle_completion(self) -> None:
        store = self.store
        parent = _telegram_task(1)
        document = _telegram_task(
            2,
            content="[document attached: rota.pdf]",
            attachment=AttachmentRef(
                uri="file:///var/lib/chatting/attachments/rota.pdf",
                name="rota.pdf",
            ),
        )
        store.stage_inbox_task(parent)
        store.stage_inbox_task(document)
        store.claim_next_inbox_task()
        claimed = store.claim_conversation_followups(parent_task_id=parent.task_id)

        self.assertEqual(
            claimed[0].task_message.envelope.attachments[0].name, "rota.pdf"
        )
        self.assertTrue(store.mark_inbox_reply_delivered(parent_task_id=parent.task_id))
        closing = store.list_closing_inbox_followups(parent_task_id=parent.task_id)
        self.assertEqual(
            closing[0].task_message.envelope.content,
            "[document attached: rota.pdf]",
        )
        completed = store.finish_inbox_task(parent_task_id=parent.task_id)
        self.assertEqual(
            [item.task_message.task_id for item in completed], [document.task_id]
        )
        self.assertEqual(
            store.get_inbox_task(task_id=document.task_id).state, "completed"
        )

    def test_reply_for_attached_followup_closes_entire_bundle(self) -> None:
        """A recovery reply scoped to a follow-up must not replay that turn."""
        store = self.store
        parent = _telegram_task(1)
        followup = _telegram_task(2, content="Known. Migrating to new host")
        store.stage_inbox_task(parent)
        store.stage_inbox_task(followup)
        store.claim_next_inbox_task()
        store.claim_conversation_followups(parent_task_id=parent.task_id)

        self.assertTrue(
            store.mark_inbox_reply_delivered(parent_task_id=followup.task_id)
        )
        self.assertEqual(store.get_inbox_task(task_id=parent.task_id).state, "closing")
        self.assertEqual(
            store.get_inbox_task(task_id=followup.task_id).state, "closing"
        )

        store.finish_inbox_task(parent_task_id=parent.task_id)

        self.assertEqual(
            store.get_inbox_task(task_id=parent.task_id).state, "completed"
        )
        self.assertEqual(
            store.get_inbox_task(task_id=followup.task_id).state, "completed"
        )
        self.assertIsNone(store.claim_next_inbox_task())

    def test_restart_requeues_unfinished_work_but_preserves_delivered_bundle(
        self,
    ) -> None:
        store = self.store
        unfinished = _telegram_task(1, target="unfinished")
        delivered = _telegram_task(2, target="delivered")
        delivered_followup = _telegram_task(3, target="delivered")
        for task in (unfinished, delivered, delivered_followup):
            store.stage_inbox_task(task)
        store.claim_next_inbox_task()
        store.claim_next_inbox_task()
        store.claim_conversation_followups(parent_task_id=delivered.task_id)
        store.mark_inbox_reply_delivered(parent_task_id=delivered.task_id)

        store.recover_inbox_tasks()

        self.assertEqual(
            store.get_inbox_task(task_id=unfinished.task_id).state, "pending"
        )
        recovered = store.claim_next_inbox_task()
        assert recovered is not None
        self.assertEqual(recovered.task_message.task_id, delivered.task_id)
        self.assertEqual(recovered.state, "closing")
