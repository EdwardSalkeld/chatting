"""Worker entrypoint: consume task queue, execute, publish egress events."""

from __future__ import annotations

import argparse
import fcntl
import http.client
import json
import logging
import os
import shlex
import sys
import tempfile
import time
from pathlib import Path
from typing import Mapping

from app.broker import (
    BBMBQueueAdapter,
    EgressQueueMessage,
    TASK_QUEUE_NAME,
)
from app.egress_client import DEFAULT_HANDLER_EGRESS_URL, submit_egress
from app.worker.activity import (
    DEFAULT_ACTIVITY_HOST,
    DEFAULT_ACTIVITY_PORT,
    WorkerActivityMonitor,
    WorkerActivityServer,
    start_worker_activity_server,
)
from app.worker.executor import CodexExecutor, Executor
from app.state import SQLiteStateStore
from app.worker.inbox import HEARTBEATS, InboxCollector
from app.worker.notification_triage import (
    from_environment as notification_triage_from_environment,
)
from app.worker.personal_inbox import collector_from_environment
from app.worker.pr_registration import register_pr
from app.worker.supervisor import SupervisorPool
from app.worker.runtime import (
    build_coalesced_task_result,
    build_recovered_delivered_task_result,
    process_task_message,
)

WORKER_CONFIG_PATH_ENV_VAR = "CHATTING_WORKER_CONFIG_PATH"
WORKER_DB_PATH_ENV_VAR = "CHATTING_WORKER_DB_PATH"
LOGGER = logging.getLogger(__name__)
ALLOWED_WORKER_CONFIG_KEYS = frozenset(
    {
        "activity_port",
        "bbmb_address",
        "codex_command",
        "codex_working_dir",
        "workspace_root",
        "instructions_repo",
        "db_path",
        "handler_egress_url",
        "handler_api_url",
        "max_attempts",
        "max_loops",
        "poll_timeout_seconds",
        "sleep_seconds",
        "executor_pool_size",
        "speculative_work",
    }
)


def _log_worker_processed(*, task_id: str, result) -> None:
    if result.run_record.result_status in {"execution_error", "dead_letter"}:
        LOGGER.warning(
            "worker_processed run_id=%s task_id=%s egress_messages=%s result_status=%s "
            "reason_codes=%s attempt_count=%s",
            result.run_record.run_id,
            task_id,
            len(result.egress_messages),
            result.run_record.result_status,
            ",".join(result.reason_codes) if result.reason_codes else "none",
            result.attempt_count,
        )
        return
    LOGGER.info(
        "worker_processed run_id=%s task_id=%s egress_messages=%s result_status=%s",
        result.run_record.run_id,
        task_id,
        len(result.egress_messages),
        result.run_record.result_status,
    )


def _configure_logging(*, slot: int | None = None) -> None:
    if logging.getLogger().handlers:
        return
    context = f" slot={slot}" if slot is not None else ""
    logging.basicConfig(
        level=logging.INFO,
        format=f"%(asctime)s %(levelname)s %(name)s{context} %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S%z",
    )


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the chatting worker process.")
    parser.add_argument("--config", help="Path to JSON config file.")
    return parser.parse_args()


def _load_config(
    config_path: str | None, environ: Mapping[str, str] | None = None
) -> dict[str, object]:
    env = os.environ if environ is None else environ
    path = config_path
    if path is None:
        raw_env_path = env.get(WORKER_CONFIG_PATH_ENV_VAR)
        if raw_env_path is not None:
            if not raw_env_path.strip():
                raise ValueError(f"{WORKER_CONFIG_PATH_ENV_VAR} must not be empty")
            path = raw_env_path

    if not path:
        return {}
    payload = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise ValueError("config file must contain a JSON object")
    return payload


def unknown_config_keys(config: dict[str, object]) -> list[str]:
    return sorted(set(config) - ALLOWED_WORKER_CONFIG_KEYS)


def _resolve_str(config_value: object, *, default_value: str, setting_name: str) -> str:
    if config_value is None:
        return default_value
    if not isinstance(config_value, str) or not config_value.strip():
        raise ValueError(f"config {setting_name} must be a non-empty string")
    return config_value


def _resolve_optional_str(config_value: object, *, setting_name: str) -> str | None:
    if config_value is None:
        return None
    return _resolve_str(config_value, default_value="", setting_name=setting_name)


def worker_db_path(config: dict[str, object]) -> str | None:
    """Return the running worker's resolved database, or its configured path."""
    value = os.environ.get(WORKER_DB_PATH_ENV_VAR, config.get("db_path"))
    return _resolve_optional_str(value, setting_name="db_path")


def _resolve_int(
    config_value: object, *, default_value: int, setting_name: str, minimum: int = 1
) -> int:
    if config_value is None:
        return default_value
    if (
        not isinstance(config_value, int)
        or isinstance(config_value, bool)
        or config_value < minimum
    ):
        bound = "positive" if minimum > 0 else "non-negative"
        raise ValueError(f"config {setting_name} must be a {bound} integer")
    return config_value


def _resolve_positive_float(
    config_value: object, *, default_value: float, setting_name: str
) -> float:
    candidate = default_value if config_value is None else config_value
    if isinstance(candidate, bool) or not isinstance(candidate, (int, float)):
        raise ValueError(f"config {setting_name} must be numeric")
    parsed = float(candidate)
    if parsed <= 0:
        raise ValueError(f"config {setting_name} must be positive")
    return parsed


def _build_executor(
    config: dict[str, object], config_path: str | None
) -> CodexExecutor:
    codex_working_dir = _resolve_optional_str(
        config.get("codex_working_dir"), setting_name="codex_working_dir"
    )
    workspace_root = _resolve_optional_str(
        config.get("workspace_root"), setting_name="workspace_root"
    )
    if workspace_root is not None and not Path(workspace_root).is_absolute():
        raise ValueError("workspace_root must be absolute")
    instructions_repo = _resolve_optional_str(
        config.get("instructions_repo"), setting_name="instructions_repo"
    )
    if instructions_repo is not None and not Path(instructions_repo).is_absolute():
        raise ValueError("instructions_repo must be absolute")
    command_line = _resolve_str(
        config.get("codex_command"),
        default_value="codex exec --json",
        setting_name="codex_command",
    )
    command = tuple(shlex.split(command_line))
    if not command:
        raise ValueError("codex_command must be configured")

    return CodexExecutor(
        command=command,
        cwd=codex_working_dir,
        workspace_root=workspace_root,
        instructions_repo=instructions_repo,
        env=_build_executor_env(config_path, os.environ),
    )


def _build_executor_env(
    config_path: str | None, environ: Mapping[str, str]
) -> dict[str, str] | None:
    if config_path is None:
        return None
    env = dict(environ)
    env[WORKER_CONFIG_PATH_ENV_VAR] = str(Path(config_path).resolve())
    return env


def main() -> int:
    _configure_logging()
    args = _parse_args()
    config = _load_config(args.config, os.environ)
    # Unknown keys are ignored rather than rejected so that a config written
    # for a newer or older release still starts the worker. Only the worker
    # reports them: the reply and work-item commands load the same file on
    # every call and would repeat this in each executor transcript.
    unknown_keys = unknown_config_keys(config)
    if unknown_keys:
        LOGGER.error(
            "worker_config_unknown_keys keys=%s: IGNORED. A mistyped key leaves "
            "its setting at the default; fix or remove these",
            ",".join(unknown_keys),
        )

    db_path = _resolve_str(
        config.get("db_path"),
        default_value=str(Path(tempfile.gettempdir()) / "chatting-worker-state.db"),
        setting_name="db_path",
    )
    bbmb_address = _resolve_str(
        config.get("bbmb_address"),
        default_value="127.0.0.1:9876",
        setting_name="bbmb_address",
    )
    handler_egress_url = _resolve_str(
        config.get("handler_egress_url"),
        default_value=DEFAULT_HANDLER_EGRESS_URL,
        setting_name="handler_egress_url",
    )
    handler_api_url = _resolve_str(
        config.get("handler_api_url"),
        default_value="http://127.0.0.1:9464",
        setting_name="handler_api_url",
    )
    max_attempts = _resolve_int(
        config.get("max_attempts"), default_value=2, setting_name="max_attempts"
    )
    # Tests use max_loops to stop the worker; production runs forever.
    max_loops = _resolve_int(
        config.get("max_loops"), default_value=0, setting_name="max_loops"
    )
    poll_timeout_seconds = _resolve_int(
        config.get("poll_timeout_seconds"),
        default_value=20,
        setting_name="poll_timeout_seconds",
    )
    sleep_seconds = _resolve_positive_float(
        config.get("sleep_seconds"), default_value=1.0, setting_name="sleep_seconds"
    )
    executor_pool_size = _resolve_int(
        config.get("executor_pool_size"),
        default_value=2,
        setting_name="executor_pool_size",
    )
    # Tests set 0 so parallel workers do not clash on the default port.
    activity_port = _resolve_int(
        config.get("activity_port"),
        default_value=DEFAULT_ACTIVITY_PORT,
        setting_name="activity_port",
        minimum=0,
    )

    # A restart may reclaim old leases only after the previous coordinator is
    # gone. Keep this lock for the full worker lifetime.
    lock_path = Path(f"{db_path}.worker.lock")
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    lock_fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError as exc:
        os.close(lock_fd)
        raise RuntimeError("another worker already owns this database") from exc

    store = SQLiteStateStore(db_path)
    speculative_settings = config.get("speculative_work")
    if speculative_settings is not None and not isinstance(speculative_settings, dict):
        raise ValueError("speculative_work must be an object")
    store.set_speculative_enabled(
        bool(speculative_settings and speculative_settings.get("enabled") is True)
    )
    supervisors = SupervisorPool(
        directory=Path(f"{Path(db_path).resolve()}.supervisors"),
        size=executor_pool_size,
        settings={
            "db_path": str(Path(db_path).resolve()),
            "config_path": args.config,
            "config": config,
            "max_attempts": max_attempts,
            "handler_egress_url": handler_egress_url,
        },
    )
    store.recover_inbox_tasks(
        supervised_task_ids=tuple(
            status["task_id"]
            for status in supervisors.statuses()
            if status["task_id"] is not None
        )
    )
    activity_monitor = WorkerActivityMonitor(store=store)
    activity_server: WorkerActivityServer = start_worker_activity_server(
        host=DEFAULT_ACTIVITY_HOST,
        port=activity_port,
        monitor=activity_monitor,
        secret_workspace_root=Path(
            str(
                config.get("workspace_root")
                or (
                    Path(str(config.get("codex_working_dir") or Path.cwd()))
                    / ".chatting-workspaces"
                )
            )
        ).resolve(),
    )
    broker = BBMBQueueAdapter(address=bbmb_address)
    broker.ensure_queue(TASK_QUEUE_NAME)
    broker.ensure_queue(HEARTBEATS)

    collector = InboxCollector(
        broker=broker,
        store=store,
        activity_monitor=activity_monitor,
        pickup_timeout_seconds=max(20, poll_timeout_seconds),
        capacity=executor_pool_size,
        notification_triage=notification_triage_from_environment(db_path),
    )
    collector.start()
    from app.worker.codex_quota import QuotaPoller

    quota_poller = QuotaPoller(store, _build_executor(config, args.config).command[0])
    quota_poller.start()
    # Personal mail is classified in this process but never reaches the
    # executor: it has its own queue, and the only thing this thread can do
    # with an email is ask two fixed endpoints about it.
    personal = collector_from_environment(broker, store)
    if personal is not None:
        personal.start()
    updater = None
    if config.get("instructions_repo"):
        from app.worker.workspace_instructions import UpdatePoller

        workspace_root = config.get("workspace_root") or (
            Path(str(config.get("codex_working_dir") or Path.cwd()))
            / ".chatting-workspaces"
        )
        updater = UpdatePoller(
            str(config["instructions_repo"]),
            Path(str(workspace_root)),
            handler_egress_url,
        )
    try:
        loop_count = 0
        speculative_last_poll = 0.0
        speculative_config = config.get("speculative_work")
        if speculative_config is not None and not isinstance(speculative_config, dict):
            raise ValueError("speculative_work must be an object")
        while True:
            loop_count += 1
            # Replay any egress still pending in the outbox (a prior POST that
            # failed transiently, or a crash before ack). Cheap when empty.
            _replay_egress_outbox(
                store=store,
                handler_egress_url=handler_egress_url,
                activity_monitor=activity_monitor,
            )
            if updater is not None:
                updater.poll(
                    idle=all(
                        status["state"] == "idle" for status in supervisors.statuses()
                    )
                )
            supervisors.tick()
            if (
                speculative_config
                and time.monotonic() - speculative_last_poll >= 30
                and all(status["state"] == "idle" for status in supervisors.statuses())
            ):
                from app.worker.speculative_quota import tick as speculative_tick

                speculative_last_poll = time.monotonic()
                try:
                    speculative_tick(
                        store,
                        speculative_config,
                        handler_api_url,
                    )
                except Exception:
                    LOGGER.exception("speculative_work_tick_failed")
            activity_monitor.set_supervisor_executors(
                [
                    executor
                    for status in supervisors.statuses()
                    for executor in status["active_executors"]
                ]
            )

            if max_loops and loop_count >= max_loops:
                break
            time.sleep(sleep_seconds)
        return 0
    finally:
        collector.stop()
        quota_poller.stop()
        if personal is not None:
            personal.stop()
        if max_loops:
            supervisors.drain()
        activity_server.shutdown()
        os.close(lock_fd)


def _process_claimed_task(
    *,
    store: SQLiteStateStore,
    inbox_task,
    executor: Executor,
    max_attempts: int,
    activity_monitor: WorkerActivityMonitor,
    handler_egress_url: str,
) -> None:
    task_message = inbox_task.task_message
    if inbox_task.state == "closing":
        result = build_recovered_delivered_task_result(
            store=store,
            task_message=task_message,
        )
    else:
        result = process_task_message(
            store=store,
            task_message=task_message,
            executor_impl=executor,
            max_attempts=max_attempts,
            activity_monitor=activity_monitor,
            on_pr_created=_pr_registrar(handler_egress_url, task_message.task_id),
        )
    if result.quota_retry_safe is not None:
        store.release_codex_quota_task(
            task_message.task_id, safe_to_retry=result.quota_retry_safe
        )
        _log_worker_processed(task_id=task_message.task_id, result=result)
        return
    # Supervisors only queue results: the manager alone drains the outbox, so
    # sends never run concurrently and results survive the manager's absence.
    for egress_message in result.egress_messages:
        store.queue_egress_outbox_event(egress_message)
    for followup in store.list_closing_inbox_followups(
        parent_task_id=task_message.task_id
    ):
        coalesced_result = build_coalesced_task_result(
            store=store,
            task_message=followup.task_message,
            parent_task_id=task_message.task_id,
            parent_run_id=result.run_record.run_id,
        )
        for egress_message in coalesced_result.egress_messages:
            store.queue_egress_outbox_event(egress_message)
        _log_worker_processed(
            task_id=followup.task_message.task_id, result=coalesced_result
        )
    store.finish_inbox_task(parent_task_id=task_message.task_id)
    _log_worker_processed(task_id=task_message.task_id, result=result)


def _pr_registrar(handler_egress_url: str, task_id: str):
    handler_url = handler_egress_url.rsplit("/", 1)[0]

    def register(pr_url: str) -> None:
        try:
            register_pr(handler_url, task_id=task_id, pr_url=pr_url)
        except (OSError, http.client.HTTPException) as exc:
            # The PR still exists; only later notifications lose their route.
            LOGGER.warning(
                "pr_registration_failed task_id=%s pr_url=%s error=%s",
                task_id,
                pr_url,
                exc,
            )
            return
        LOGGER.info("pr_registered task_id=%s pr_url=%s", task_id, pr_url)

    return register


def _replay_egress_outbox(
    *,
    store: SQLiteStateStore,
    handler_egress_url: str,
    activity_monitor: WorkerActivityMonitor,
) -> None:
    replayable = store.list_replayable_egress_outbox_events()
    if not replayable:
        return
    delivered = 0
    for message in replayable:
        if _deliver_egress_event(
            store=store,
            handler_egress_url=handler_egress_url,
            egress_message=message,
            activity_monitor=activity_monitor,
            publish_source="outbox_replay",
        ):
            delivered += 1
    LOGGER.info(
        "worker_egress_outbox_replayed pending=%s delivered=%s",
        len(replayable),
        delivered,
    )


def _deliver_egress_event(
    *,
    store: SQLiteStateStore,
    handler_egress_url: str,
    egress_message: EgressQueueMessage,
    activity_monitor: WorkerActivityMonitor,
    publish_source: str,
) -> bool:
    """Submit one egress event to the handler and settle its outbox row.

    Returns True when the handler accepted it (delivered). 2xx acks the row;
    a 422 is a permanent drop — logged loudly and acked so it is not retried
    forever; anything else (handler unreachable / 5xx) leaves the row pending
    for the next replay.
    """
    status_code, response = submit_egress(handler_egress_url, egress_message.to_dict())
    if status_code == 413:
        # The handler cannot inspect the sequence inside an oversized body.
        # Submit a small replacement so it can durably consume that slot.
        replacement = egress_message.to_dict()
        replacement["message"] = {
            "channel": "log",
            "target": "completion" if egress_message.event_kind == "completion" else "",
            "body": "Oversized egress payload omitted",
        }
        replacement_status, replacement_response = submit_egress(
            handler_egress_url, replacement
        )
        metadata = (
            replacement_response.get("metadata")
            if isinstance(replacement_response, dict)
            else None
        )
        accepted = (
            egress_message.event_kind == "completion"
            and (
                replacement_status in (200, 202)
                or (
                    replacement_status == 422
                    and replacement_response.get("reason") == "completed_task"
                )
            )
        ) or (
            egress_message.event_kind != "completion"
            and replacement_status == 422
            and isinstance(metadata, dict)
            and metadata.get("sequence_consumed") is True
        )
        if accepted:
            LOGGER.error(
                "worker_egress_oversized task_id=%s event_id=%s",
                egress_message.task_id,
                egress_message.event_id,
            )
            store.mark_egress_outbox_event_acked(event_id=egress_message.event_id)
            return False
        # Older handlers cannot confirm that a rejected sequence was consumed.
        # Keep the original row until a compatible handler can settle it.
        LOGGER.warning(
            "worker_egress_oversized_deferred task_id=%s event_id=%s http_status=%s",
            egress_message.task_id,
            egress_message.event_id,
            replacement_status,
        )
        return False
    reason = str(response.get("reason", "")) if isinstance(response, dict) else ""

    if status_code in (200, 202):
        store.mark_egress_outbox_event_acked(event_id=egress_message.event_id)
        activity_monitor.record_egress(
            egress_message=egress_message,
            publish_source=publish_source,
        )
        return True

    if status_code == 422:
        # The handler rejected it for good (bad payload, unknown task,
        # disallowed channel, dispatch failure). Dropping egress is an error, so
        # make it loud; ack the row so it does not replay endlessly.
        LOGGER.error(
            "worker_egress_dropped_by_handler task_id=%s event_id=%s channel=%s reason=%s",
            egress_message.task_id,
            egress_message.event_id,
            egress_message.message.channel,
            reason or "unknown",
        )
        store.mark_egress_outbox_event_acked(event_id=egress_message.event_id)
        return False

    # Handler unreachable or server error: leave the row pending for replay.
    LOGGER.warning(
        "worker_egress_delivery_deferred task_id=%s event_id=%s http_status=%s reason=%s",
        egress_message.task_id,
        egress_message.event_id,
        status_code,
        reason or "unknown",
    )
    return False


if __name__ == "__main__":
    sys.exit(main())
