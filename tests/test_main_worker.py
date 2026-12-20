import json
import tempfile
import unittest
from datetime import datetime, timezone
from dataclasses import replace
from functools import partial
from pathlib import Path
from unittest.mock import patch

from app.broker import EgressQueueMessage
from app.egress_client import submit_egress
from app.models import OutboundMessage, RunRecord
from app.state import SQLiteStateStore
from app.worker.main import (
    WORKER_CONFIG_PATH_ENV_VAR,
    WORKER_DB_PATH_ENV_VAR,
    _build_executor_env,
    _log_worker_processed,
    _load_config,
    _replay_egress_outbox,
    unknown_config_keys,
    worker_db_path,
)
from app.worker.runtime import WorkerProcessResult
from tests.test_egress_client import READ_TIMEOUT_SECONDS, egress_server


class _RecordingMonitor:
    def __init__(self) -> None:
        self.egress_calls: list[str] = []

    def record_egress(self, *, egress_message, publish_source: str) -> None:
        self.egress_calls.append(publish_source)


def _completion_egress(event_id: str = "evt:task:1:0:completion") -> EgressQueueMessage:
    return EgressQueueMessage(
        task_id="task:1",
        envelope_id="email:1",
        trace_id="trace:1",
        message=OutboundMessage(channel="log", target="task", body="done"),
        emitted_at=datetime(2026, 6, 7, 22, 30, tzinfo=timezone.utc),
        event_id=event_id,
        sequence=0,
        event_kind="completion",
    )


class ReplayEgressOutboxTests(unittest.TestCase):
    def test_oversized_message_requires_consumed_sequence_confirmation(self) -> None:
        for confirmation, remaining in ((True, 0), (False, 1)):
            with (
                self.subTest(confirmation=confirmation),
                tempfile.TemporaryDirectory() as tmpdir,
            ):
                store = SQLiteStateStore(str(Path(tmpdir) / "worker.db"))
                message = replace(
                    _completion_egress(),
                    event_kind="message",
                    message=OutboundMessage(
                        channel="telegram", target="chat", body="private content"
                    ),
                )
                store.queue_egress_outbox_event(message)
                metadata = {"sequence_consumed": True} if confirmation else {}
                with patch(
                    "app.worker.main.submit_egress",
                    side_effect=[
                        (413, {}),
                        (422, {"reason": "invalid_payload", "metadata": metadata}),
                    ],
                ) as submit:
                    _replay_egress_outbox(
                        store=store,
                        handler_egress_url="http://handler/egress",
                        activity_monitor=_RecordingMonitor(),
                    )
                self.assertEqual(
                    len(store.list_replayable_egress_outbox_events()), remaining
                )
                replacement = submit.call_args_list[1].args[1]
                self.assertEqual(replacement["sequence"], message.sequence)
                self.assertNotIn("private content", json.dumps(replacement))

    def test_oversized_completion_uses_small_completion(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            store = SQLiteStateStore(str(Path(tmpdir) / "worker.db"))
            message = _completion_egress()
            store.queue_egress_outbox_event(message)
            with patch(
                "app.worker.main.submit_egress",
                side_effect=[(413, {}), (202, {"status": "staged"})],
            ) as submit:
                _replay_egress_outbox(
                    store=store,
                    handler_egress_url="http://handler/egress",
                    activity_monitor=_RecordingMonitor(),
                )
            self.assertEqual(store.list_replayable_egress_outbox_events(), [])
            self.assertEqual(
                submit.call_args_list[1].args[1]["event_kind"], "completion"
            )

    def _run(self, submit_return):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        store = SQLiteStateStore(str(Path(tmp.name) / "worker.db"))
        monitor = _RecordingMonitor()
        store.queue_egress_outbox_event(_completion_egress())
        with patch("app.worker.main.submit_egress", return_value=submit_return):
            _replay_egress_outbox(
                store=store,
                handler_egress_url="http://handler.test/egress",
                activity_monitor=monitor,
            )
        return store, monitor

    def test_delivered_2xx_acks_outbox_and_records_activity(self) -> None:
        store, monitor = self._run((200, {"status": "completed"}))
        # Acked -> not replayable.
        self.assertEqual(store.list_replayable_egress_outbox_events(), [])
        self.assertEqual(monitor.egress_calls, ["outbox_replay"])

    def test_permanent_drop_422_is_loud_and_acked(self) -> None:
        with self.assertLogs("app.worker.main", level="ERROR") as captured:
            store, monitor = self._run(
                (422, {"status": "dropped", "reason": "disallowed_channel"})
            )
        # Acked so it does not replay forever, but not counted as delivered.
        self.assertEqual(store.list_replayable_egress_outbox_events(), [])
        self.assertEqual(monitor.egress_calls, [])
        self.assertTrue(
            any("worker_egress_dropped_by_handler" in line for line in captured.output)
        )

    def test_handler_transport_failures_leave_event_pending(self) -> None:
        with egress_server("close_mid_body") as (url, received):
            tmp = tempfile.TemporaryDirectory()
            self.addCleanup(tmp.cleanup)
            store = SQLiteStateStore(str(Path(tmp.name) / "worker.db"))
            monitor = _RecordingMonitor()
            store.queue_egress_outbox_event(_completion_egress())
            with patch(
                "app.worker.main.submit_egress",
                partial(submit_egress, timeout_seconds=READ_TIMEOUT_SECONDS),
            ):
                _replay_egress_outbox(
                    store=store,
                    handler_egress_url=url,
                    activity_monitor=monitor,
                )
            self.assertEqual(len(received), 1)
            self.assertEqual(len(store.list_replayable_egress_outbox_events()), 1)
            self.assertEqual(monitor.egress_calls, [])


class MainWorkerTests(unittest.TestCase):
    def test_resolved_supervisor_db_path_wins_over_missing_or_stale_config(
        self,
    ) -> None:
        with patch.dict("os.environ", {WORKER_DB_PATH_ENV_VAR: "/actual/worker.db"}):
            self.assertEqual(worker_db_path({}), "/actual/worker.db")
            self.assertEqual(
                worker_db_path({"db_path": "/stale.db"}), "/actual/worker.db"
            )

    def test_load_config_keeps_unknown_keys_for_the_worker_to_report(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            config_path = Path(tmpdir) / "worker.json"
            config_path.write_text(
                json.dumps(
                    {
                        "bbmb_address": "127.0.0.1:9876",
                        "surprise": True,
                        "activity_port": 0,
                    }
                ),
                encoding="utf-8",
            )

            payload = _load_config(str(config_path))

        self.assertEqual(payload["activity_port"], 0)
        self.assertEqual(unknown_config_keys(payload), ["surprise"])
        self.assertEqual(unknown_config_keys({"bbmb_address": "127.0.0.1:9876"}), [])

    def test_build_executor_env_propagates_cli_config_path(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            config_path = Path(tmpdir) / "worker.json"
            config_path.write_text("{}", encoding="utf-8")

            env = _build_executor_env(str(config_path), {"PATH": "/usr/bin"})

        self.assertIsNotNone(env)
        assert env is not None
        self.assertEqual(env["PATH"], "/usr/bin")
        self.assertEqual(
            env[WORKER_CONFIG_PATH_ENV_VAR],
            str(config_path.resolve()),
        )

    def test_log_worker_processed_includes_failure_context(self):
        result = WorkerProcessResult(
            run_record=RunRecord(
                run_id="run:task:1:123",
                envelope_id="email:1",
                source="email",
                workflow="default",
                latency_ms=12,
                result_status="dead_letter",
                created_at=datetime(2026, 6, 7, 22, 30, tzinfo=timezone.utc),
            ),
            egress_messages=[],
            dead_lettered=True,
            attempt_count=2,
            reason_codes=["retry_exhausted"],
            error_summary="RuntimeError: executor down",
        )
        with self.assertLogs("app.worker.main", level="WARNING") as captured:
            _log_worker_processed(task_id="task:1", result=result)
        self.assertEqual(len(captured.output), 1)
        self.assertNotIn("executor down", captured.output[0])
        for field in (
            "result_status=dead_letter",
            "reason_codes=retry_exhausted",
            "attempt_count=2",
        ):
            self.assertIn(field, captured.output[0])
