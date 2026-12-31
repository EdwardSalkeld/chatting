import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread

from app.broker import BBMBQueueAdapter, FileUnavailable
from app.broker.local_bbmb_client import MAX_FILE_SIZE
from app.state import SQLiteStateStore
from app.worker.activity import WorkerActivityMonitor
from app.worker.inbox import InboxCollector
from tests.e2e.handler_command import message_handler_command
from tests.e2e.servers import require_bbmb_server, reserve_port, wait_for_port

PHOTO = b"\xff\xd8 photo \x00 bytes"
REPORT = b"%PDF-1.4 report \x00 bytes"


class _Telegram(BaseHTTPRequestHandler):
    """Offers one photo message and records uploaded documents."""

    uploads: list[bytes] = []

    def do_GET(self) -> None:
        if self.path.startswith("/file/"):
            self._reply(PHOTO)
        elif "/getFile" in self.path:
            self._result({"file_path": "photos/leaf.jpg"})
        elif "offset=" in self.path:
            time.sleep(0.1)
            self._result([])
        else:
            message = {
                "message_id": 7,
                "date": int(time.time()),
                "chat": {"id": 42, "type": "private"},
                "caption": "what is this?",
                "photo": [{"file_id": "p", "file_unique_id": "p"}],
            }
            self._result([{"update_id": 1, "message": message}])

    def do_POST(self) -> None:
        self.uploads.append(
            self.path.encode() + self.rfile.read(int(self.headers["Content-Length"]))
        )
        self._result({"message_id": 8})

    def _result(self, result: object) -> None:
        self._reply(json.dumps({"ok": True, "result": result}).encode())

    def _reply(self, body: bytes) -> None:
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: object) -> None:
        pass


class AttachmentTests(unittest.TestCase):
    def test_files_travel_both_ways_without_a_shared_folder(self) -> None:
        binary = require_bbmb_server(self).resolve()
        repo_root = Path(__file__).resolve().parents[2]
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)

        def start(command: list[str], **kwargs: object) -> None:
            log = (root / "processes.log").open("a")
            self.addCleanup(log.close)
            process = subprocess.Popen(
                command, stdout=log, stderr=subprocess.STDOUT, **kwargs
            )
            self.addCleanup(process.wait, timeout=15)
            self.addCleanup(process.terminate)

        telegram = ThreadingHTTPServer(("127.0.0.1", 0), _Telegram)
        self.addCleanup(telegram.server_close)
        self.addCleanup(telegram.shutdown)
        Thread(target=telegram.serve_forever, daemon=True).start()

        bbmb_port, egress_port = reserve_port(), reserve_port()
        address = f"127.0.0.1:{bbmb_port}"
        start(
            [
                str(binary),
                f"--port={bbmb_port}",
                f"--metrics-port={reserve_port()}",
                f"--db={root}/bbmb.db",
            ]
        )
        wait_for_port("127.0.0.1", bbmb_port, timeout_seconds=5)
        handler_config = root / "handler.json"
        handler_config.write_text(
            json.dumps(
                {
                    "db_path": str(root / "handler.db"),
                    "bbmb_address": address,
                    "poll_interval_seconds": 0.1,
                    "metrics_port": reserve_port(),
                    "egress_http_port": egress_port,
                    "webhook_http_port": 0,
                    "allowed_egress_channels": ["telegram", "log"],
                    "telegram_enabled": True,
                    "telegram_bot_token_env": "TEST_TELEGRAM_TOKEN",
                    "telegram_api_base_url": f"http://127.0.0.1:{telegram.server_port}",
                    "telegram_allowed_chat_ids": ["42"],
                }
            )
        )
        start(
            message_handler_command(handler_config),
            cwd=repo_root,
            env={**os.environ, "TEST_TELEGRAM_TOKEN": "token"},
        )
        wait_for_port("127.0.0.1", egress_port, timeout_seconds=60)

        broker = BBMBQueueAdapter(address=address)
        worker_db = str(root / "worker.db")
        store = SQLiteStateStore(worker_db)
        collector = InboxCollector(
            broker,
            store,
            WorkerActivityMonitor(store=store),
            30,
            workspace_root=root / "workspaces",
        )
        deadline = time.monotonic() + 20
        while (claimed := store.claim_next_inbox_task()) is None:
            self.assertLess(
                time.monotonic(), deadline, (root / "processes.log").read_text()
            )
            collector.collect_available()
            time.sleep(0.1)
        task = claimed.task_message
        (attachment,) = task.envelope.attachments
        self.assertEqual(attachment.name, "leaf.jpg")
        saved = Path(attachment.uri.removeprefix("file://"))
        self.assertEqual(saved.read_bytes(), PHOTO)
        self.assertTrue(
            saved.is_relative_to(root / "workspaces" / str(task.work_item_id))
        )

        report = root / "report.pdf"
        report.write_bytes(REPORT)
        report.chmod(0o600)
        spec = root / "spec.json"
        spec.write_text(
            json.dumps(
                {
                    "task_id": task.task_id,
                    "channel": "telegram",
                    "target": "42",
                    "message": "Here it is",
                    "attachment_path": str(report),
                }
            )
        )
        worker_config = root / "worker.json"
        worker_config.write_text(
            json.dumps(
                {
                    "db_path": worker_db,
                    "bbmb_address": address,
                    "handler_egress_url": f"http://127.0.0.1:{egress_port}/egress",
                }
            )
        )
        reply = subprocess.run(
            [sys.executable, "-m", "app.main_reply", "--spec-file", str(spec)],
            cwd=repo_root,
            env={**os.environ, "CHATTING_WORKER_CONFIG_PATH": str(worker_config)},
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(reply.returncode, 0, reply.stderr)
        (upload,) = _Telegram.uploads
        self.assertIn(b"/sendDocument", upload)
        self.assertIn(b'filename="report.pdf"', upload)
        self.assertIn(REPORT, upload)

        # Only the inbound photo is left to expire; the sent copy is deleted.
        self.assertEqual(len(list((root / "bbmb.db.files").iterdir())), 1)

    def test_large_files_and_missing_files(self) -> None:
        binary = require_bbmb_server(self).resolve()
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        port = reserve_port()
        server = subprocess.Popen(
            [
                str(binary),
                f"--port={port}",
                f"--metrics-port={reserve_port()}",
                f"--db={tmp.name}/bbmb.db",
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        self.addCleanup(server.wait, timeout=5)
        self.addCleanup(server.terminate)
        wait_for_port("127.0.0.1", port, timeout_seconds=5)
        broker = BBMBQueueAdapter(address=f"127.0.0.1:{port}")
        data = b"\x00\xff" * (MAX_FILE_SIZE // 2)
        uri = broker.put_file(data)
        self.assertEqual(broker.get_file(uri), data)
        broker.delete_file(uri)
        with self.assertRaises(FileUnavailable):
            broker.get_file(uri)


if __name__ == "__main__":
    unittest.main()
