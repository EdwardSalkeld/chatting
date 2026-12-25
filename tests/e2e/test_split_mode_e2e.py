import json
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from datetime import datetime, timezone
from http.client import RemoteDisconnected
from pathlib import Path
from unittest.mock import patch
from urllib.request import urlopen

from app.state import SQLiteStateStore
from app.worker import speculative_quota
from tests.e2e.exec_backend import use_exec_backend
from tests.e2e.handler_command import message_handler_command
from tests.e2e.servers import require_bbmb_server, reserve_port, wait_for_port


def _seed_schedule(
    handler_db_path: Path,
    *,
    job_name: str,
    content: str,
    cron: str,
    context_refs: list[str],
    reply_channel_type: str,
    reply_channel_target: str,
) -> None:
    # The handler's schedule connector reads active schedules from its DB, not
    # from a file, so seed the row the same way the API/UI would. Column layout
    # mirrors the handler's schedules table; created_at uses RFC3339 so the Go
    # store's parseTimestamp accepts it.
    now = datetime.now(timezone.utc).isoformat()
    connection = sqlite3.connect(str(handler_db_path))
    try:
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS schedules (
                row_id INTEGER PRIMARY KEY AUTOINCREMENT,
                schedule_id TEXT NOT NULL,
                version INTEGER NOT NULL,
                status TEXT NOT NULL,
                job_name TEXT NOT NULL,
                content TEXT NOT NULL,
                cron TEXT NOT NULL,
                timezone TEXT NOT NULL,
                context_refs TEXT NOT NULL,
                prompt_context TEXT NOT NULL,
                reply_channel_type TEXT NOT NULL,
                reply_channel_target TEXT NOT NULL,
                created_at TEXT NOT NULL,
                created_by TEXT NOT NULL,
                superseded_at TEXT
            )
            """
        )
        connection.execute(
            """
            INSERT INTO schedules (
                schedule_id, version, status, job_name, content, cron, timezone,
                context_refs, prompt_context, reply_channel_type,
                reply_channel_target, created_at, created_by, superseded_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                "sched_ci_split_smoke",
                1,
                "active",
                job_name,
                content,
                cron,
                "UTC",
                json.dumps(context_refs),
                "[]",
                reply_channel_type,
                reply_channel_target,
                now,
                "test",
                None,
            ),
        )
        connection.commit()
    finally:
        connection.close()


class SplitModeE2ETests(unittest.TestCase):
    def _schedule_speculative_reminder(
        self, worker_store: SQLiteStateStore, handler_url: str, config: dict
    ) -> str:
        now = time.time()
        worker_store.record_codex_quota(
            {
                "ordinary_usage_allowed": True,
                "windows": [
                    {
                        "duration_minutes": 10080,
                        "used_percent": 80,
                        "resets_at": now + 100,
                    }
                ],
            },
            now,
        )
        reminder_id = None

        def lose_response(request, *, timeout):
            nonlocal reminder_id
            with urlopen(request, timeout=timeout) as response:
                self.assertEqual(response.status, 201)
                reminder_id = json.load(response)["reminder"]["reminder_id"]
            # The handler committed, but the worker did not receive the result.
            raise RemoteDisconnected("simulated lost reminder response")

        with (
            patch("app.worker.speculative_quota.urllib.request.urlopen", lose_response),
            self.assertRaises(RemoteDisconnected),
        ):
            speculative_quota.tick(worker_store, config, handler_url, now=now)

        self.assertTrue(
            speculative_quota.tick(worker_store, config, handler_url, now=now + 1)
        )
        task_id = f"task:reminder:{reminder_id}:1"
        with sqlite3.connect(worker_store.db_path) as connection:
            runs = connection.execute("SELECT task_id FROM speculative_runs").fetchall()
        self.assertEqual(runs, [(task_id,)])
        return task_id

    def test_split_mode_roundtrip_with_real_bbmb_server(self) -> None:
        server_bin = require_bbmb_server(self)

        repo_root = Path(__file__).resolve().parents[2]
        fake_codex = str(repo_root / "tests" / "e2e" / "fake_codex.py")
        bbmb_port = reserve_port()
        bbmb_metrics_port = reserve_port()
        handler_metrics_port = reserve_port()
        egress_http_port = reserve_port()
        handler_api_url = f"http://127.0.0.1:{handler_metrics_port}"
        speculative_config = {
            "enabled": True,
            "repositories": [str(repo_root)],
            "jobs": [{"name": "smoke", "prompt": "CI reminder smoke task"}],
        }
        bbmb_address = f"127.0.0.1:{bbmb_port}"
        server_proc: subprocess.Popen[str] | None = None
        worker_proc: subprocess.Popen[str] | None = None
        handler_proc: subprocess.Popen[str] | None = None

        with tempfile.TemporaryDirectory() as tmpdir:
            temp_root = Path(tmpdir)
            handler_db_path = temp_root / "handler.db"
            worker_db_path = temp_root / "worker.db"
            use_exec_backend(worker_db_path)
            handler_config_path = temp_root / "message-handler.json"
            worker_config_path = temp_root / "worker.json"

            handler_config_path.write_text(
                json.dumps(
                    {
                        "db_path": str(handler_db_path),
                        "bbmb_address": bbmb_address,
                        "poll_interval_seconds": 0.1,
                        "metrics_port": handler_metrics_port,
                        "allowed_egress_channels": ["log"],
                        "egress_http_port": egress_http_port,
                        # This roundtrip does not use webhook ingress. Avoid
                        # competing with other handlers for its default port.
                        "webhook_http_port": 0,
                    }
                ),
                encoding="utf-8",
            )

            # The connector reads active schedules from the handler DB (not a
            # file), so seed the smoke schedule before the handler starts.
            _seed_schedule(
                handler_db_path,
                job_name="ci-split-smoke",
                content="CI smoke task",
                cron="* * * * *",
                context_refs=[f"repo:{repo_root}"],
                reply_channel_type="log",
                reply_channel_target="ci-split-smoke",
            )
            worker_config_path.write_text(
                json.dumps(
                    {
                        "db_path": str(worker_db_path),
                        "workspace_root": str(
                            Path(worker_db_path).parent / "workspaces"
                        ),
                        "bbmb_address": bbmb_address,
                        "max_attempts": 2,
                        "poll_timeout_seconds": 1,
                        "sleep_seconds": 0.05,
                        "activity_port": 0,
                        "codex_command": f"{sys.executable} {fake_codex}",
                        "handler_egress_url": f"http://127.0.0.1:{egress_http_port}/egress",
                        "handler_api_url": handler_api_url,
                        "speculative_work": speculative_config,
                    }
                ),
                encoding="utf-8",
            )

            try:
                server_proc = subprocess.Popen(
                    [
                        str(server_bin),
                        f"--port={bbmb_port}",
                        f"--metrics-port={bbmb_metrics_port}",
                        f"--db={temp_root}/bbmb.db",
                    ],
                    cwd=repo_root,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                )
                wait_for_port("127.0.0.1", bbmb_port, timeout_seconds=5.0)

                handler_proc = subprocess.Popen(
                    message_handler_command(handler_config_path),
                    cwd=repo_root,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                )
                wait_for_port("127.0.0.1", egress_http_port, timeout_seconds=30.0)
                wait_for_port("127.0.0.1", handler_metrics_port, timeout_seconds=5.0)
                worker_store = SQLiteStateStore(str(worker_db_path))
                reminder_task_id = self._schedule_speculative_reminder(
                    worker_store, handler_api_url, speculative_config
                )

                # Supervisors outlive the manager, so a pipe would stay open.
                worker_log = temp_root / "worker.log"
                with worker_log.open("w") as output:
                    worker_proc = subprocess.Popen(
                        [
                            sys.executable,
                            "-m",
                            "app.worker.main",
                            "--config",
                            str(worker_config_path),
                        ],
                        cwd=repo_root,
                        stdout=output,
                        stderr=subprocess.STDOUT,
                        text=True,
                    )

                # Manager ticks do not wait for executors. A fixed tick count
                # can stop collection before both tasks are claimed under load.
                # Wait for the actual outcomes, keeping the handler available
                # until both tasks have completed and the manager has delivered
                # their queued completions.
                deadline = time.monotonic() + 30
                while time.monotonic() < deadline:
                    if (
                        worker_proc.poll() is not None
                        or handler_proc.poll() is not None
                    ):
                        break
                    # A task's inbox row completes only after its completion
                    # is queued, so this also waits for the outbox to drain.
                    with sqlite3.connect(str(worker_db_path)) as worker_db:
                        finished = {
                            task_id
                            for (task_id,) in worker_db.execute(
                                "SELECT task_id FROM worker_inbox WHERE state = 'completed'"
                            )
                        }
                    if (
                        reminder_task_id in finished
                        and any(
                            task_id.startswith("task:cron:ci-split-smoke:")
                            for task_id in finished
                        )
                        and not worker_store.list_replayable_egress_outbox_events()
                    ):
                        break
                    time.sleep(0.05)
                if worker_proc.poll() is None:
                    worker_proc.terminate()
                worker_proc.wait(timeout=15)
                handler_proc.terminate()
                handler_out, handler_err = handler_proc.communicate(timeout=15)
            finally:
                for proc in (handler_proc, worker_proc, server_proc):
                    if proc is None:
                        continue
                    if proc.poll() is None:
                        proc.terminate()
                        try:
                            proc.wait(timeout=5)
                        except subprocess.TimeoutExpired:
                            proc.kill()
                            proc.wait(timeout=5)
                    if proc.stdout is not None:
                        proc.stdout.close()
                    if proc.stderr is not None:
                        proc.stderr.close()

                from tests.e2e.worker_cleanup import stop_test_supervisors

                stop_test_supervisors(worker_db_path)

            logs = worker_log.read_text()
            # The handler runs until we terminate it, so a clean self-exit (0)
            # or the SIGTERM we send are both fine; anything else is a crash.
            self.assertIn(
                handler_proc.returncode,
                (0, -signal.SIGTERM),
                msg=f"message-handler exited unexpectedly\nstdout:\n{handler_out}\nstderr:\n{handler_err}",
            )
            self.assertIn(
                worker_proc.returncode,
                (0, -signal.SIGTERM),
                msg=f"worker exited non-zero\n{logs}",
            )

            succeeded = {
                run.envelope_id
                for run in SQLiteStateStore(str(worker_db_path)).list_runs()
                if run.result_status == "success"
            }
            self.assertRegex(logs, r"slot=\d+ worker_processed run_id=")
            self.assertFalse(
                list(Path(f"{worker_db_path}.supervisors").glob("supervisor-*.log"))
            )
            cron_runs = sorted(
                e for e in succeeded if e.startswith("cron:ci-split-smoke:")
            )
            self.assertTrue(cron_runs, msg=f"missing successful cron run\n{logs}")
            self.assertIn(
                reminder_task_id.removeprefix("task:"),
                succeeded,
                msg=f"missing successful one-off reminder run\n{logs}",
            )

            expected_task_id = f"task:{cron_runs[0]}"
            expected_event_id = f"evt:{expected_task_id}:0:completion:internal"
            with sqlite3.connect(str(handler_db_path)) as connection:
                dispatched = connection.execute(
                    "SELECT 1 FROM dispatched_event_ids WHERE task_id = ? AND event_id = ?",
                    (expected_task_id, expected_event_id),
                ).fetchone()
                self.assertIsNotNone(dispatched)
                reminders = connection.execute(
                    "SELECT reminder_id, revision, status, fired_at FROM reminders"
                ).fetchall()
            self.assertEqual(
                len(reminders), 1, msg=f"unexpected reminders: {reminders}"
            )
            reminder_id, revision, reminder_status, fired_at = reminders[0]
            self.assertEqual(
                f"task:reminder:{reminder_id}:{revision}", reminder_task_id
            )
            self.assertEqual(reminder_status, "fired")
            self.assertIsNotNone(fired_at)
