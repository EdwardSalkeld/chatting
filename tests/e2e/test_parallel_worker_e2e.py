"""Run the real worker against a private BBMB server and timed executors."""

import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

from app.broker import BBMBQueueAdapter, TaskQueueMessage
from app.broker.constants import WORK_QUEUE_PREFIX
from app.models import ReplyChannel, TaskEnvelope
from app.state import SQLiteStateStore
from app.worker.supervisor import request
from tests.e2e.exec_backend import use_exec_backend
from tests.e2e.servers import require_bbmb_server, reserve_port, is_port_open


def _task(number: int, item: str, duration: float) -> TaskQueueMessage:
    envelope = TaskEnvelope(
        id=f"parallel-smoke:{number}",
        source="im",
        received_at=datetime.now(timezone.utc),
        actor="parallel-smoke",
        content=f"sleep:{duration}",
        attachments=[],
        context_refs=[],
        reply_channel=ReplyChannel(type="log", target="parallel-smoke"),
        dedupe_key=f"parallel-smoke:{number}",
    )
    return replace(
        TaskQueueMessage.from_envelope(envelope, trace_id=f"parallel-smoke:{number}"),
        work_item_id=item,
    )


def _start_broker(binary: str, root: Path) -> tuple[subprocess.Popen, int]:
    # BBMB requires explicit ports. Another pytest worker can claim either
    # between reserve_port closing its socket and BBMB binding its listeners.
    log = root / "bbmb.log"
    for _ in range(3):
        port, metrics = reserve_port(), reserve_port()
        while metrics == port:
            metrics = reserve_port()
        with log.open("wb") as output:
            server = subprocess.Popen(
                [
                    binary,
                    f"--port={port}",
                    f"--metrics-port={metrics}",
                    f"--db={root}/bbmb.db",
                ],
                stdout=subprocess.DEVNULL,
                stderr=output,
            )
        try:
            deadline = time.monotonic() + 5
            while server.poll() is None:
                # An unrelated listener can also answer a TCP probe.
                if (
                    f"TCP server listening on :{port}" in log.read_text()
                    and is_port_open("127.0.0.1", metrics)
                    and server.poll() is None
                ):
                    return server, port
                if time.monotonic() >= deadline:
                    raise TimeoutError(f"BBMB startup timed out: {log.read_text()}")
                time.sleep(0.05)
            error = log.read_text()
            if "address already in use" not in error:
                raise RuntimeError(f"BBMB exited with {server.returncode}: {error}")
        except BaseException:
            server.kill()
            server.wait()
            raise
    raise RuntimeError(f"BBMB could not bind after three attempts: {error}")


class ParallelWorkerE2ETests(unittest.TestCase):
    def test_broker_reselects_a_stolen_port(self):
        binary = str(require_bbmb_server(self))
        with tempfile.TemporaryDirectory() as tmp, socket.socket() as occupied:
            occupied.bind(("127.0.0.1", 0))
            stolen = occupied.getsockname()[1]
            ports = iter([stolen])
            reserve_port_original = reserve_port
            with patch(
                f"{__name__}.reserve_port",
                side_effect=lambda: next(ports, None) or reserve_port_original(),
            ):
                server, port = _start_broker(binary, Path(tmp))
            try:
                self.assertNotEqual(port, stolen)
                self.assertTrue(is_port_open("127.0.0.1", port))
            finally:
                server.kill()
                server.wait()

    def test_broker_reports_database_failure(self):
        binary = str(require_bbmb_server(self))
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "bbmb.db").mkdir()
            with self.assertRaisesRegex(RuntimeError, "bbmb.db"):
                _start_broker(binary, root)

    def test_two_items_overlap_and_same_item_serializes(self) -> None:
        server_bin = str(require_bbmb_server(self))
        repo_root = Path(__file__).resolve().parents[2]
        fake = repo_root / "tests/e2e/parallel_fake_codex.py"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            db = root / "worker.db"
            use_exec_backend(db)
            events = root / "events.jsonl"
            config = root / "worker.json"
            server, port = _start_broker(server_bin, root)
            worker = None
            try:
                config.write_text(
                    json.dumps(
                        {
                            "db_path": str(db),
                            "bbmb_address": f"127.0.0.1:{port}",
                            "handler_egress_url": "http://127.0.0.1:1/egress",
                            "codex_command": f"{sys.executable} {fake} {events}",
                            "workspace_root": str(root / "workspaces"),
                            "executor_pool_size": 2,
                            "activity_port": 0,
                            "poll_timeout_seconds": 1,
                            "sleep_seconds": 0.05,
                        }
                    ),
                    encoding="utf-8",
                )
                broker = BBMBQueueAdapter(address=f"127.0.0.1:{port}")
                for task in (
                    _task(1, "item_parallel_a", 0.8),
                    _task(2, "item_parallel_a", 0.1),
                    _task(3, "item_parallel_b", 0.8),
                ):
                    broker.publish_json(
                        WORK_QUEUE_PREFIX + task.work_item_id, task.to_dict()
                    )
                worker = subprocess.Popen(
                    [sys.executable, "-m", "app.worker.main", "--config", str(config)],
                    cwd=repo_root,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    text=True,
                    start_new_session=True,
                )
                deadline = time.monotonic() + 15
                store = SQLiteStateStore(str(db))
                while time.monotonic() < deadline:
                    if all(
                        (
                            inbox := store.get_inbox_task(
                                task_id=f"task:parallel-smoke:{n}"
                            )
                        )
                        is not None
                        and inbox.state == "completed"
                        for n in (1, 2, 3)
                    ):
                        break
                    time.sleep(0.05)
                else:
                    self.fail("timed out waiting for three worker runs")
                log = [json.loads(line) for line in events.read_text().splitlines()]
                first, second, other = (
                    {
                        event["phase"]: event["at"]
                        for event in log
                        if event["task_id"] == f"task:parallel-smoke:{n}"
                    }
                    for n in (1, 2, 3)
                )
                self.assertLess(other["start"], first["end"])
                self.assertLess(first["start"], other["end"])
                self.assertGreaterEqual(second["start"], first["end"])
                self.assertEqual(
                    store.inbox_queue_summary(),
                    {"queued": 0, "running": 0, "oldest_queued_at": None},
                )

                # Kill the manager while work is live. Detached supervisors
                # and their executors must continue, then be adopted unchanged.
                interrupted = _task(4, "item_parallel_restart", 2.0)
                broker.publish_json(
                    WORK_QUEUE_PREFIX + interrupted.work_item_id, interrupted.to_dict()
                )
                deadline = time.monotonic() + 8
                while time.monotonic() < deadline:
                    if events.exists() and any(
                        entry["task_id"] == interrupted.task_id
                        and entry["phase"] == "start"
                        for entry in (
                            json.loads(line) for line in events.read_text().splitlines()
                        )
                    ):
                        break
                    time.sleep(0.05)
                else:
                    self.fail("interrupted executor did not start")
                directory = Path(f"{db}.supervisors")
                before = [
                    request(directory / f"supervisor-{n}.sock", "status")
                    for n in (1, 2)
                ]
                os.kill(worker.pid, signal.SIGKILL)
                worker.wait(timeout=5)
                worker = subprocess.Popen(
                    [sys.executable, "-m", "app.worker.main", "--config", str(config)],
                    cwd=repo_root,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    text=True,
                    start_new_session=True,
                )
                deadline = time.monotonic() + 12
                while time.monotonic() < deadline:
                    inbox = store.get_inbox_task(task_id=interrupted.task_id)
                    if inbox is not None and inbox.state == "completed":
                        break
                    time.sleep(0.05)
                else:
                    self.fail("interrupted task was not recovered")
                completed = [
                    run
                    for run in store.list_runs()
                    if run.envelope_id == interrupted.envelope.id
                ]
                self.assertEqual(len(completed), 1)
                after = [
                    request(directory / f"supervisor-{n}.sock", "status")
                    for n in (1, 2)
                ]
                self.assertEqual([s["pid"] for s in before], [s["pid"] for s in after])
                restarts = [
                    json.loads(line)
                    for line in events.read_text().splitlines()
                    if json.loads(line)["task_id"] == interrupted.task_id
                ]
                self.assertEqual(
                    [event["phase"] for event in restarts], ["start", "end"]
                )
            finally:
                for process in (worker, server):
                    if process is not None and process.poll() is None:
                        process.terminate()
                        try:
                            process.wait(timeout=5)
                        except subprocess.TimeoutExpired:
                            process.kill()
                            process.wait(timeout=5)
                from tests.e2e.worker_cleanup import stop_test_supervisors

                stop_test_supervisors(db)
