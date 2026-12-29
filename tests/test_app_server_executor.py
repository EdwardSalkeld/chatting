from dataclasses import replace
import fcntl
import json
from pathlib import Path
import os
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from app.model_command import parse_model_command
from app.models import ExecutionResult
from app.state import SQLiteStateStore
from app.worker.activity import WorkerActivityMonitor
from app.worker.executor.app_server import AppServerExecutor
from app.worker.executor.app_server_session import Session, compact_journals
from app.worker.executor.codex import CodexExecutor
from app.worker.executor.conversation import ConversationExecutor
from app.worker.maintenance import run_maintenance
from app.worker.runtime import process_task_message
from tests.test_worker_inbox import _telegram_task


class AppServerExecutorTests(unittest.TestCase):
    def setUp(self):
        # macOS's default TMPDIR is long enough to exceed the Unix socket limit
        # after the session ID is appended. /tmp is short and private directories
        # are still created by TemporaryDirectory.
        self.temporary = tempfile.TemporaryDirectory(
            prefix="chat-sessions-", dir="/tmp" if sys.platform == "darwin" else None
        )
        self.root = Path(self.temporary.name)
        self.log = self.root / "peer.jsonl"
        self.store = SQLiteStateStore(str(self.root / "worker.db"))
        self.executor = (
            AppServerExecutor(
                command=(
                    sys.executable,
                    "-u",
                    str(Path(__file__).with_name("fake_app_server.py")),
                    str(self.log),
                ),
                cwd=str(self.root),
                workspace_root=str(self.root / "work"),
                session_root=str(self.root / "sessions"),
                idle_seconds=0.5,
                timeout_seconds=3,
                history_store=self.store,
                model_tier="high",
            )
            .for_conversation("conversation-a")
            .for_workspace(work_item_id="item_a")
        )

    def wait_for_idle_owners(self):
        deadline = time.monotonic() + max(4, self.executor.idle_seconds + 2)
        while (
            list(self.root.glob("sessions/*/rpc.sock")) and time.monotonic() < deadline
        ):
            time.sleep(0.025)

    def tearDown(self):
        self.wait_for_idle_owners()
        self.temporary.cleanup()

    def calls(self, method):
        return [
            entry
            for entry in map(json.loads, self.log.read_text().splitlines())
            if entry.get("method") == method
        ]

    def test_background_occurrences_get_fresh_threads_and_retry_journals(self):
        first, second = _telegram_task(901), _telegram_task(902)
        for task in (first, second):
            executor = self.executor.for_background_task(task.task_id)
            result = executor.execute(task.envelope)
            self.assertEqual(result.errors, [])
            self.assertEqual(executor.execute(task.envelope), result)
        # Interactive work continues separately in the same workspace.
        self.assertEqual(self.executor.execute(_telegram_task(903).envelope).errors, [])
        turns = self.calls("turn/start")
        self.assertEqual(len(turns), 3)
        self.assertEqual(len({t["params"]["threadId"] for t in turns}), 3)
        self.assertEqual(len({t["params"]["cwd"] for t in turns}), 1)

    def test_message_after_quota_discard_continues_same_thread(self):
        task = _telegram_task(998)
        self.store.stage_inbox_task(task)
        self.assertIsNotNone(self.store.claim_next_inbox_task())
        self.assertEqual(self.executor.execute(task.envelope).errors, [])
        original = self.calls("turn/start")[-1]["params"]["threadId"]
        self.store.park_codex_quota_task(task.task_id)
        self.store.release_codex_quota_task(task.task_id, safe_to_retry=True)
        self.assertEqual(self.executor.execute(_telegram_task(999).envelope).errors, [])
        self.assertEqual(len(self.calls("turn/start")), 2)
        self.assertEqual(self.calls("turn/start")[-1]["params"]["threadId"], original)

    def test_instruction_revision_change_resumes_same_thread_between_turns(self):
        executor = replace(self.executor, instructions_revision="revision-a")
        self.assertEqual(executor.execute(_telegram_task(801).envelope).errors, [])
        self.assertEqual(executor.execute(_telegram_task(802).envelope).errors, [])
        original = self.calls("turn/start")[0]["params"]["threadId"]
        self.assertEqual(len(self.calls("initialize")), 1)
        changed = replace(executor, instructions_revision="revision-b")
        self.assertEqual(changed.execute(_telegram_task(803).envelope).errors, [])
        self.assertEqual(len(self.calls("initialize")), 2)
        self.assertEqual(
            self.calls("thread/resume")[-1]["params"]["threadId"], original
        )
        self.assertEqual(self.calls("turn/start")[-1]["params"]["threadId"], original)

    def test_reuses_process_and_thread_changes_cwd_and_model_and_caches_retry(self):
        # Leave enough time for the database and retry work between requests on CI.
        self.executor = replace(self.executor, idle_seconds=10)
        first = _telegram_task(1)
        self.store.stage_inbox_task(first)
        output = []
        executor = self.executor.with_output_callback(
            lambda stream, content: output.append((stream, content))
        )
        result = executor.execute(first.envelope)
        self.assertEqual(result.errors, [])
        self.assertTrue(output)
        self.assertIn("item/completed", result.stdout)
        # A transport retry with the same request must not start a new turn.
        self.assertEqual(executor.execute(first.envelope), result)
        second = _telegram_task(2)
        self.store.stage_inbox_task(second)
        executor = executor.for_model("low")
        self.assertEqual(executor.execute(second.envelope).errors, [])
        turns = self.calls("turn/start")
        self.assertEqual(len(turns), 2)
        self.assertEqual(len(self.calls("initialize")), 1)
        self.assertEqual(len(self.calls("thread/start")), 1)
        self.assertEqual(turns[0]["pid"], turns[1]["pid"])
        self.assertEqual(turns[0]["params"]["threadId"], turns[1]["params"]["threadId"])
        self.assertTrue(turns[1]["params"]["cwd"].endswith("item_a"))
        self.assertEqual(turns[0]["params"]["model"], "gpt-6.1-sol")
        self.assertEqual(turns[1]["params"]["model"], "gpt-6-luna")
        payload = json.loads(turns[1]["params"]["input"][0]["text"])
        self.assertNotIn("termination_contract", payload)
        self.assertNotIn("recent_history", payload)
        self.assertIn("session_contract", payload)
        self.assertEqual(payload["task"]["task_id"], second.task_id)

    def test_idle_expiry_resumes_saved_thread_and_other_conversation_is_isolated(self):
        self.assertEqual(self.executor.execute(_telegram_task(1).envelope).errors, [])
        thread = self.calls("turn/start")[0]["params"]["threadId"]
        self.wait_for_idle_owners()
        self.assertFalse(list(self.root.glob("sessions/*/rpc.sock")))
        self.assertEqual(self.executor.execute(_telegram_task(2).envelope).errors, [])
        resume = self.calls("thread/resume")[0]["params"]
        self.assertEqual(resume["threadId"], thread)
        self.assertTrue(resume["excludeTurns"])
        # Full access and no approvals apply to new and resumed threads alike.
        for params in (self.calls("thread/start")[0]["params"], resume):
            self.assertEqual(params["sandbox"], "danger-full-access")
            self.assertEqual(params["approvalPolicy"], "never")
        other = self.executor.for_conversation("conversation-b")
        self.assertEqual(other.execute(_telegram_task(3).envelope).errors, [])
        self.assertEqual(self.calls("turn/start")[-1]["params"]["threadId"], thread)
        other = other.for_workspace(work_item_id="item_b")
        self.assertEqual(other.execute(_telegram_task(4).envelope).errors, [])
        self.assertNotEqual(self.calls("turn/start")[-1]["params"]["threadId"], thread)

    def test_idle_handover_waits_for_old_owner_before_starting_new_one(self):
        self.assertEqual(self.executor.execute(_telegram_task(701).envelope).errors, [])
        self.wait_for_idle_owners()
        owner = next(self.root.glob("sessions/*/owner.lock"))
        # Reproduce the interval after the listener closes but before the
        # previous owner has finished shutting down and released its lock.
        holder = subprocess.Popen(
            [
                sys.executable,
                "-u",
                "-c",
                "import fcntl,sys,time; f=open(sys.argv[1],'a+'); "
                "fcntl.flock(f,fcntl.LOCK_EX); print('locked',flush=True); time.sleep(0.75)",
                str(owner),
            ],
            stdout=subprocess.PIPE,
            text=True,
        )
        try:
            self.assertEqual(holder.stdout.readline().strip(), "locked")
            result = self.executor.execute(_telegram_task(702).envelope)
            self.assertEqual(result.errors, [])
            self.assertEqual(len(self.calls("turn/start")), 2)
            self.assertEqual(len(self.calls("thread/resume")), 1)
        finally:
            holder.wait(timeout=5)
            holder.stdout.close()

    def test_failed_interrupted_protocol_and_timeout_turns_are_errors_without_replay(
        self,
    ):
        for number, content in enumerate(
            ("fail", "interrupt", "crash", "unsupported", "timeout"), 1
        ):
            with self.subTest(content=content):
                executor = replace(
                    self.executor.for_workspace(work_item_id=f"item_{content}"),
                    timeout_seconds=1,
                )
                task = _telegram_task(number, content=content)
                first = executor.execute(task.envelope)
                self.assertTrue(first.errors)
                self.assertEqual(executor.execute(task.envelope).errors, first.errors)
        self.assertEqual(len(self.calls("turn/start")), 5)

    def test_live_legacy_owner_retires_and_thread_resumes_under_item_identity(self):
        first = _telegram_task(1)
        self.store.stage_inbox_task(first)
        legacy = "conv_before_upgrade"
        old_executor = replace(self.executor, work_item_id=None, conversation_id=legacy)
        self.assertEqual(old_executor.execute(first.envelope).errors, [])
        thread = self.calls("turn/start")[-1]["params"]["threadId"]
        with sqlite3.connect(self.root / "worker.db") as db:
            db.execute("UPDATE work_items SET origin_conversation_id = ?", (legacy,))
        executor = self.executor.for_workspace(work_item_id=first.work_item_id)
        self.assertEqual(executor.execute(_telegram_task(2).envelope).errors, [])
        self.assertEqual(self.calls("thread/resume")[-1]["params"]["threadId"], thread)

    def test_webhook_on_telegram_item_can_complete_without_visible_reply(self):
        task = _telegram_task(1)
        task = replace(task, envelope=replace(task.envelope, source="webhook"))
        self.store.stage_inbox_task(task)
        self.store.set_work_model_tier(work_item_id=task.work_item_id, tier="high")
        result = process_task_message(
            store=self.store,
            task_message=task,
            executor_impl=self.executor,
            max_attempts=1,
            activity_monitor=WorkerActivityMonitor(store=self.store),
        )
        self.assertNotIn("missing_visible_reply", result.reason_codes)
        self.assertEqual(len(self.calls("turn/start")), 1)

    def test_multiple_live_legacy_sessions_preserve_retries_in_a_fresh_thread(self):
        first, second = _telegram_task(1), _telegram_task(2)
        self.store.stage_inbox_task(first)
        old = replace(self.executor, work_item_id=None)
        first_result = old.for_conversation("conv_old_a").execute(first.envelope)
        second_result = old.for_conversation("conv_old_b").execute(second.envelope)
        self.assertEqual(first_result.errors, [])
        self.assertEqual(second_result.errors, [])
        old_threads = {call["params"]["threadId"] for call in self.calls("turn/start")}
        with sqlite3.connect(self.root / "worker.db") as db:
            for legacy in ("conv_old_a", "conv_old_b"):
                db.execute(
                    "INSERT INTO work_item_session_aliases VALUES (?, ?)",
                    (first.work_item_id, legacy),
                )
        executor = self.executor.for_workspace(work_item_id=first.work_item_id)
        # Simulate retries after completion but before worker acknowledgement.
        # Both results must survive without another turn or thread adoption.
        self.assertEqual(executor.execute(first.envelope), first_result)
        self.assertEqual(executor.execute(second.envelope), second_result)
        self.assertEqual(len(self.calls("turn/start")), 2)
        self.assertEqual(executor.execute(_telegram_task(3).envelope).errors, [])
        self.assertEqual(len(self.calls("turn/start")), 3)
        self.assertNotIn(
            self.calls("turn/start")[-1]["params"]["threadId"], old_threads
        )
        self.assertEqual(executor.execute(first.envelope), first_result)
        self.assertEqual(len(self.calls("turn/start")), 3)

    def test_low_model_escalation_is_returned_to_worker(self):
        result = self.executor.for_model("low").execute(
            _telegram_task(1, content="escalate").envelope
        )
        self.assertEqual(result.errors, [])
        self.assertEqual(result.escalation_reason, "Needs a broader change")

    def test_owner_death_leaves_uncertain_turn_blocked_after_restart(self):
        killed = False

        def output(name, content):
            nonlocal killed
            if (
                not killed
                and name == "stdout"
                and '"method": "item/started"' in content
            ):
                killed = True
                owner = next(self.root.glob("sessions/*/owner.lock"))
                os.kill(int(owner.read_text()), signal.SIGKILL)

        task = _telegram_task(1, content="timeout")
        first = self.executor.with_output_callback(output).execute(task.envelope)
        self.assertTrue(first.errors)
        self.assertTrue(killed)
        second = self.executor.execute(_telegram_task(2).envelope)
        self.assertIn("uncertain_request", second.errors[0])
        self.assertEqual(len(self.calls("turn/start")), 1)

    def test_configuration_change_retires_idle_owner_before_retry(self):
        self.assertEqual(self.executor.execute(_telegram_task(1).envelope).errors, [])
        changed = replace(
            self.executor, env={**os.environ, "CHATTING_SESSION_TEST": "new"}
        )
        task = _telegram_task(2)
        self.assertEqual(changed.execute(task.envelope).errors, [])
        self.assertEqual(len(self.calls("turn/start")), 2)
        self.assertEqual(len(self.calls("thread/resume")), 1)

    def test_settled_journal_loses_output_but_never_reexecutes(self):
        task = _telegram_task(1)
        self.store.stage_inbox_task(task)
        root = Path(self.store.db_path + ".sessions")
        executor = replace(self.executor, session_root=str(root))
        result = executor.execute(task.envelope)
        self.assertTrue(result.stdout)
        journal = next(root.glob("*/request-*.json"))
        self.assertEqual(json.loads(journal.read_text())["task_id"], task.task_id)

        def cleanup():
            return run_maintenance(self.store.db_path, '{"retention_days":14}')[
                "journal_outputs"
            ]

        self.assertEqual(cleanup(), 0)
        self.store.finish_inbox_task(parent_task_id=task.task_id)
        self.assertEqual(cleanup(), 0)
        with sqlite3.connect(self.store.db_path) as db:
            db.execute("UPDATE worker_inbox SET updated_at='2000-01-01'")
        deadline = time.monotonic() + 5
        while (journal.parent / "rpc.sock").exists() and time.monotonic() < deadline:
            time.sleep(0.025)
        self.assertEqual(cleanup(), 0)  # The journal itself is still recent.
        os.utime(journal, (1, 1))
        self.assertEqual(cleanup(), 1)
        self.assertEqual(cleanup(), 0)
        saved = json.loads(journal.read_text())["result"]
        self.assertNotIn("stdout", saved)
        self.assertNotIn("stderr", saved)
        self.assertEqual(
            executor.execute(task.envelope), replace(result, stdout=None, stderr=None)
        )
        self.assertEqual(len(self.calls("turn/start")), 1)

    def test_cleanup_skips_busy_uncertain_legacy_and_unsettled_journals(self):
        directory = self.root / "private" / "session"
        directory.mkdir(parents=True, mode=0o700)
        (directory / "startup.lock").touch()
        owner = directory / "owner.lock"
        owner.touch()
        outcome = {
            "errors": ["failed"],
            "escalation_reason": "retry",
            "stderr": "large",
        }
        cases = {
            "done": {"task_id": "done", "result": outcome},
            "active": {"task_id": "active", "result": outcome},
            "missing": {"task_id": "missing", "result": outcome},
            "legacy": {"result": outcome},
            "submitted": {"task_id": "done", "state": "submitted"},
        }
        for name, record in cases.items():
            file = directory / f"request-{name}.json"
            file.write_text(json.dumps(record))
            os.utime(file, (1, 1))
        broken = directory / "request-broken.json"
        broken.write_text("{")
        os.utime(broken, (1, 1))
        with sqlite3.connect(self.store.db_path) as db:
            db.executemany(
                """INSERT INTO worker_inbox(task_id,conversation_id,state,task_payload_json,staged_at,updated_at)
                VALUES (?,'conv',?,'{}','2000-01-01','2000-01-01')""",
                [("done", "completed"), ("active", "active")],
            )
            db.commit()

            def clean():
                return compact_journals(db, directory.parent, cutoff=2)

            with owner.open() as held:
                fcntl.flock(held, fcntl.LOCK_EX)
                self.assertEqual(clean(), 0)
            pending = directory / "pending.json"
            pending.write_text("{}")
            self.assertEqual(clean(), 0)
            pending.unlink()
            with self.assertLogs(level="WARNING"):
                self.assertEqual(clean(), 1)
        self.assertEqual(broken.read_text(), "{")
        cases["done"] = {
            "result": ExecutionResult(
                errors=["failed"], escalation_reason="retry"
            ).to_dict()
        }
        for name, record in cases.items():
            self.assertEqual(
                json.loads((directory / f"request-{name}.json").read_text()), record
            )

    def test_crash_journal_blocks_other_requests_without_starting_app_server(self):
        directory = self.root / "journal"
        directory.mkdir()
        (directory / ("request-" + "a" * 64 + ".json")).write_text(
            json.dumps({"state": "submitted"})
        )
        (directory / "pending.json").write_text(json.dumps({"request_id": "a" * 64}))
        session = Session(directory, {"command": ["does-not-exist"]})
        result = session.execute({"request_id": "b" * 64}, lambda *_: None)
        self.assertIn("uncertain_request", result.errors[0])
        self.assertIsNone(session.server)

    def test_command_selects_conversation_and_does_not_run_a_model(self):
        task = _telegram_task(1, content="/executor app-server")
        self.assertEqual(parse_model_command(task.envelope), ("executor", "app-server"))
        self.store.stage_inbox_task(task)
        result = process_task_message(
            store=self.store,
            task_message=task,
            executor_impl=self.executor,
            max_attempts=1,
            activity_monitor=WorkerActivityMonitor(store=self.store),
        )
        self.assertEqual(result.reason_codes, ["conversation_executor_command"])
        conversation = self.store.get_inbox_task(task_id=task.task_id).conversation_id
        self.assertEqual(
            self.store.get_conversation_executor(conversation_id=conversation),
            "app-server",
        )
        self.assertFalse(self.log.exists())
        self.assertEqual(
            parse_model_command(
                _telegram_task(2, content="[thread_id=99] /executor@bot exec").envelope
            ),
            ("executor", "exec"),
        )

    def test_selector_and_missing_reply_recovery_use_the_same_thread(self):
        task = _telegram_task(1)
        self.store.stage_inbox_task(task)
        conversation = self.store.get_inbox_task(task_id=task.task_id).conversation_id
        selector = ConversationExecutor(
            legacy=CodexExecutor(), persistent=self.executor, store=self.store
        )
        with patch.object(
            AppServerExecutor, "execute", return_value=ExecutionResult(errors=[])
        ) as persistent:
            selector.execute(task.envelope)
            persistent.assert_called_once()
        self.store.set_conversation_executor(
            conversation_id=conversation, backend="exec"
        )
        with patch.object(
            CodexExecutor, "execute", return_value=ExecutionResult(errors=[])
        ) as legacy:
            selector.execute(task.envelope)
            legacy.assert_called_once()
        self.store.set_conversation_executor(
            conversation_id=conversation, backend="app-server"
        )
        self.store.set_work_model_tier(work_item_id=task.work_item_id, tier="high")
        # The fake peer never sends a visible reply, so a second turn must
        # attempt recovery, then fail the delivery gate.
        result = process_task_message(
            store=self.store,
            task_message=task,
            executor_impl=selector,
            max_attempts=1,
            activity_monitor=WorkerActivityMonitor(store=self.store),
        )
        self.assertIn("missing_visible_reply", result.reason_codes)
        self.assertEqual(len(self.calls("turn/start")), 2)
        self.assertEqual(len(self.calls("thread/start")), 1)
