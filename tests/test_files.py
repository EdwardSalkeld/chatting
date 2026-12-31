import tempfile
import unittest
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import Mock, patch

from app import main_fetch_file
from app.broker import BrokerOperationError, PickedMessage, TaskQueueMessage
from app.files import safe_name, save_attachments
from app.models import AttachmentRef, ReplyChannel, TaskEnvelope
from app.state import SQLiteStateStore
from app.worker.activity import WorkerActivityMonitor
from app.worker.inbox import InboxCollector
from tests.fake_files import FakeFileBroker


def _task(*attachments: AttachmentRef) -> TaskQueueMessage:
    envelope = TaskEnvelope(
        id="telegram:1",
        source="im",
        received_at=datetime(2026, 12, 31, tzinfo=timezone.utc),
        actor="alice",
        content="see attached",
        attachments=list(attachments),
        context_refs=[],
        reply_channel=ReplyChannel(type="telegram", target="1"),
        dedupe_key="telegram:1",
    )
    return replace(
        TaskQueueMessage.from_envelope(envelope, trace_id="trace:1"),
        work_item_id="item_1",
    )


class FilesTests(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name) / "workspaces"
        self.broker = FakeFileBroker()

    def test_attachments_become_private_workspace_files(self):
        # Equal names must not overwrite each other.
        refs = [
            AttachmentRef(uri=self.broker.put_file(data), name="../report.pdf")
            for data in (b"one", b"two")
        ]
        local = AttachmentRef(uri="file:///srv/old/photo.jpg", name="photo.jpg")
        original = _task(*refs, local)
        task = save_attachments(original, self.broker, self.root)
        self.assertEqual(task.envelope.content, "see attached")
        *saved, untouched = task.envelope.attachments
        self.assertEqual(untouched, local)
        for item, data in zip(saved, (b"one", b"two"), strict=True):
            path = Path(item.uri.removeprefix("file://"))
            self.assertTrue(path.is_relative_to(self.root / "item_1"))
            self.assertEqual(path.read_bytes(), data)
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)
            self.assertEqual(list(path.parent.iterdir()), [path])
            self.assertEqual(item.name, "../report.pdf")

        # A redelivery after the broker expired its copies changes nothing.
        self.broker.files.clear()
        self.assertEqual(save_attachments(original, self.broker, self.root), task)

    def test_missing_attachment_is_reported_to_the_agent(self):
        task = save_attachments(
            _task(AttachmentRef(uri="bbmb://expired", name="menu.pdf")),
            self.broker,
            self.root,
        )
        self.assertEqual(task.envelope.attachments, [])
        self.assertEqual(
            task.envelope.content,
            "see attached\n\n[attachment no longer available: menu.pdf]",
        )

    def test_broker_failure_leaves_the_task_unclaimed(self):
        ref = AttachmentRef(uri=self.broker.put_file(b"data"), name="a.txt")
        broker = Mock()
        broker.get_file.side_effect = BrokerOperationError("offline")
        broker.pickup_json.return_value = PickedMessage(
            guid="g", receipt="r", payload=_task(ref).to_dict()
        )
        store = SQLiteStateStore(str(self.root.parent / "worker.db"))
        collector = InboxCollector(
            broker,
            store,
            WorkerActivityMonitor(store=store),
            20,
            workspace_root=self.root,
        )
        with self.assertRaises(BrokerOperationError):
            collector.collect_once("chatting.tasks.v2.item_1")
        self.assertIsNone(store.claim_next_inbox_task())
        broker.ack.assert_not_called()

    def test_safe_name(self):
        for name, expected in (
            (None, "attachment"),
            ("..", "attachment"),
            ("../../etc/passwd", ".._.._etc_passwd"),
            ("a\x00b\nc.txt", "a_b_c.txt"),
            ("réport.pdf", "réport.pdf"),
        ):
            with self.subTest(name=name):
                self.assertEqual(safe_name(name), expected)
        long = safe_name("é" * 300 + ".pdf")
        self.assertTrue(long.endswith("é.pdf"))
        self.assertLessEqual(len(long.encode()), 200)

    def test_fetch_command(self):
        uri = self.broker.put_file(b"data")
        target = self.root / "report.pdf"
        for source, code in ((uri, 0), ("bbmb://expired", 1)):
            with (
                self.subTest(source=source),
                patch("app.main_fetch_file.BBMBQueueAdapter", return_value=self.broker),
                patch("sys.argv", ["main_fetch_file", source, str(target)]),
                patch("sys.stderr"),
                patch("builtins.print"),
            ):
                self.assertEqual(main_fetch_file.main(), code)
        self.assertEqual(target.read_bytes(), b"data")


if __name__ == "__main__":
    unittest.main()
