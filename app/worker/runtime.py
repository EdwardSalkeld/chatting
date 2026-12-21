"""Worker-side task processing for BBMB split architecture."""

from __future__ import annotations

import json
import time
from dataclasses import replace
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Callable, cast

from app.broker import EgressQueueMessage, TaskQueueMessage, build_task_egress
from app.worker.executor import Executor, SupervisedReplyRecoveryExecutor, UsageReporter
from app.internal_heartbeat import (
    INTERNAL_HEARTBEAT_TARGET,
    INTERNAL_REPLY_CHANNEL_TYPE,
    is_internal_heartbeat_envelope,
)
from app.usage_command import format_usage_report, is_usage_command_envelope
from app.internal_notices import is_internal_telegram_channel_not_enabled_envelope
from app.models import AuditEvent, RunRecord
from app.timefmt import format_utc
from app.model_command import MODELS, parse_model_command
from app.worker.model_router import choose_model
from app.state import SQLiteStateStore
from app.worker.pr_registration import created_pr_url
from app.worker.maintenance import is_maintenance, run_maintenance

if TYPE_CHECKING:
    from app.worker.activity import WorkerActivityMonitor


@dataclass(frozen=True)
class WorkerProcessResult:
    """Outcome of one worker task processing run."""

    run_record: RunRecord
    egress_messages: list[EgressQueueMessage]
    dead_lettered: bool
    attempt_count: int
    reason_codes: list[str]
    error_summary: str | None
    quota_retry_safe: bool | None = None


def process_task_message(
    *,
    store: SQLiteStateStore,
    task_message: TaskQueueMessage,
    executor_impl: Executor,
    max_attempts: int,
    activity_monitor: WorkerActivityMonitor,
    on_pr_created: Callable[[str], None] | None = None,
) -> WorkerProcessResult:
    """Process one task message and persist run/audit records."""
    if max_attempts <= 0:
        raise ValueError("max_attempts must be positive")

    envelope = task_message.envelope
    if store.codex_quota_retry_count(task_message.task_id):
        context = envelope.prompt_context
        envelope = replace(
            envelope,
            prompt_context=replace(
                context,
                task_instructions=[
                    *context.task_instructions,
                    "A previous attempt was interrupted. Review earlier context and actual external state before continuing; do not repeat completed side effects.",
                ],
            ),
        )
    if is_maintenance(envelope):
        counts = run_maintenance(store.db_path, envelope.content)
        emitted_at = datetime.now(timezone.utc)
        return _finish_local_task(
            store=store,
            task_message=task_message,
            created_at=emitted_at,
            latency_ms=_latency_since_emitted(task_message, emitted_at),
            reason_code="database_maintenance",
            detail={
                **_local_execution_detail(task_message),
                "egress_message_count": 1,
                "maintenance": counts,
            },
            egress_messages=build_completion_egress_messages(task_message=task_message),
        )
    if is_internal_telegram_channel_not_enabled_envelope(envelope):
        return _process_internal_telegram_channel_not_enabled_notice(
            store=store,
            task_message=task_message,
        )
    if is_internal_heartbeat_envelope(envelope):
        return _process_internal_heartbeat(
            store=store,
            task_message=task_message,
        )
    if is_usage_command_envelope(envelope):
        return _process_usage_command(
            store=store,
            task_message=task_message,
            executor_impl=executor_impl,
        )
    model_command = parse_model_command(envelope)
    if model_command is not None:
        return _process_work_item_command(
            store=store, task_message=task_message, command=model_command
        )

    run_id = f"run:{task_message.task_id}:{time.time_ns()}"
    started = time.perf_counter()

    reason_codes: list[str] = []
    result_status = "dead_letter"
    attempt_count = 0
    last_error: str | None = None
    last_error_stage: str | None = None
    execution_payload: dict[str, object] | None = None
    egress_messages: list[EgressQueueMessage] = []
    executor_launch_count = 0
    used_supervised_recovery = False
    quota_retry_safe: bool | None = None
    inbox_task = store.get_inbox_task(task_id=task_message.task_id)
    assignment = store.get_work_assignment(task_id=task_message.task_id)
    explicit_finish = bool(
        assignment
        and store.get_work_explicit_finish(work_item_id=assignment.work_item_id)
    )
    executor_backend = (
        store.get_conversation_executor(conversation_id=inbox_task.conversation_id)
        if inbox_task
        else "exec"
    )
    if executor_backend == "app-server":
        explicit_finish = False
    backend_selector = getattr(executor_impl, "select_backend", None)
    if inbox_task and callable(backend_selector):
        # Freeze selection for this task, including recovery and model escalation.
        executor_impl = cast(
            Executor,
            backend_selector(
                conversation_id=inbox_task.conversation_id, backend=executor_backend
            ),
        )
    model_tier = (
        store.get_work_model_tier(work_item_id=assignment.work_item_id)
        if assignment is not None
        else "high"
    )
    model_decision = None
    # Scheduled occurrences are independent jobs, not continuations of the
    # workspace's interactive model choice. The bounded router fails to high.
    with store._transaction() as connection:
        speculative = connection.execute(
            "SELECT tier FROM speculative_runs WHERE task_id = ?",
            (task_message.task_id,),
        ).fetchone()
    if speculative:
        model_tier = speculative["tier"]
    elif model_tier == "auto" or envelope.source == "cron":
        model_decision = choose_model(store=store, envelope=envelope)
        model_tier = model_decision.tier
    escalation_reason: str | None = None
    supervised = not explicit_finish and _should_run_supervised_recovery(task_message)

    for attempt in range(1, max_attempts + 1):
        attempt_count = attempt

        try:
            active_executor = _executor_chain(
                executor_impl,
                store=store,
                task_message=task_message,
                activity_monitor=activity_monitor,
                run_id=run_id,
                work_item_id=assignment.work_item_id if assignment else None,
                model_tier=model_tier,
                supervised=supervised,
                on_pr_created=on_pr_created,
            )
            executor_launch_count += 1
            activity_monitor.record_executor_started(
                task_message=task_message,
                attempt=executor_launch_count,
            )
            execution_result = active_executor.execute(envelope)
            if (
                model_tier == "low"
                and execution_result.escalation_reason
                and not execution_result.errors
                and store.count_conversation_bundle_main_reply_egress_events(
                    parent_task_id=task_message.task_id
                )
                == 0
            ):
                escalation_reason = execution_result.escalation_reason
                model_tier = "high"
                if isinstance(active_executor, SupervisedReplyRecoveryExecutor):
                    executor_launch_count = active_executor.last_launch_count
                high_executor = _executor_chain(
                    executor_impl,
                    store=store,
                    task_message=task_message,
                    activity_monitor=activity_monitor,
                    run_id=run_id,
                    work_item_id=assignment.work_item_id if assignment else None,
                    model_tier="high",
                    supervised=supervised,
                    on_pr_created=on_pr_created,
                )
                context = envelope.prompt_context
                high_envelope = replace(
                    envelope,
                    prompt_context=replace(
                        context,
                        task_instructions=[
                            *context.task_instructions,
                            f"{MODELS['low']} requested a task-only handoff to {MODELS['high']}. Its findings: "
                            + escalation_reason,
                        ],
                    ),
                )
                executor_launch_count += 1
                activity_monitor.record_executor_started(
                    task_message=task_message, attempt=executor_launch_count
                )
                execution_result = high_executor.execute(high_envelope)
                if isinstance(high_executor, SupervisedReplyRecoveryExecutor):
                    executor_launch_count += high_executor.last_launch_count - 1
                    used_supervised_recovery = high_executor.last_recovery_attempted
            elif isinstance(active_executor, SupervisedReplyRecoveryExecutor):
                executor_launch_count = active_executor.last_launch_count
                used_supervised_recovery = active_executor.last_recovery_attempted
            # Activity events already persist the streamed transcript. Keep the
            # in-memory result intact for recovery, but audit only its outcome.
            execution_payload = {
                key: value
                for key, value in execution_result.to_dict().items()
                if key not in {"stdout", "stderr"}
            }

            published_incremental_reply_count = (
                store.count_conversation_bundle_main_reply_egress_events(
                    parent_task_id=task_message.task_id
                )
            )
            reason_codes = []
            if execution_result.errors and _is_codex_quota_error(
                execution_result.errors
            ):
                store.park_codex_quota_task(task_message.task_id)
                quota_retry_safe = (
                    attempt == 1
                    and executor_launch_count == 1
                    and published_incremental_reply_count == 0
                    and escalation_reason is None
                    and not used_supervised_recovery
                    and _quota_failed_before_tools(execution_result.stdout)
                )
                reason_codes = ["codex_quota_exhausted"]
                result_status = "execution_error"
                egress_messages = []
                break
            if execution_result.errors:
                reason_codes.append("executor_reported_errors")
            if (
                _requires_visible_telegram_reply(task_message)
                and not explicit_finish
                and not execution_result.errors
                and published_incremental_reply_count == 0
            ):
                reason_codes.append("missing_visible_reply")
            if store.has_unresolved_attached_followups(
                parent_task_id=task_message.task_id
            ):
                reason_codes.append("unresolved_conversation_followups")
            result_status = _result_status(reason_codes)

            egress_messages = build_completion_egress_messages(
                task_message=task_message,
                visible_error_body=_build_visible_error_body(
                    task_message=task_message,
                    reason_codes=reason_codes,
                    execution_errors=execution_result.errors,
                    last_error=None,
                ),
            )
            break
        except Exception as exc:  # noqa: BLE001
            last_error = f"{type(exc).__name__}: {exc}"
            last_error_stage = "executor"
            activity_monitor.record_executor_failure(
                task_message=task_message,
                attempt=executor_launch_count or attempt,
                error=last_error,
            )
            if attempt == max_attempts:
                reason_codes = ["retry_exhausted"]
                result_status = "dead_letter"
                egress_messages = build_completion_egress_messages(
                    task_message=task_message,
                    visible_error_body=_build_visible_error_body(
                        task_message=task_message,
                        reason_codes=reason_codes,
                        execution_errors=[],
                        last_error=last_error,
                    ),
                )

    latency_ms = int((time.perf_counter() - started) * 1000)
    run_record = RunRecord(
        run_id=run_id,
        envelope_id=envelope.id,
        source=envelope.source,
        workflow="default",
        latency_ms=latency_ms,
        result_status=result_status,
        created_at=datetime.now(timezone.utc),
    )
    run_record = _with_work_item(store, task_message, run_record)
    store.append_run(run_record)

    store.append_audit_event(
        AuditEvent(
            run_id=run_record.run_id,
            envelope_id=run_record.envelope_id,
            source=run_record.source,
            workflow=run_record.workflow,
            result_status=run_record.result_status,
            detail={
                "trace_id": task_message.trace_id,
                "task_id": task_message.task_id,
                "reason_codes": reason_codes,
                "attempt_count": attempt_count,
                "executor_launch_count": executor_launch_count,
                "executor_backend": executor_backend,
                "max_attempts": max_attempts,
                "last_error": last_error,
                "last_error_stage": last_error_stage,
                "supervised_recovery_used": used_supervised_recovery,
                "execution_result": execution_payload,
                "model_tier": store.get_work_model_tier(
                    work_item_id=assignment.work_item_id
                )
                if assignment is not None
                else "high",
                "executed_model_tier": model_tier,
                "auto_model_decision": model_decision.to_dict()
                if model_decision is not None
                else None,
                "escalation_reason": escalation_reason,
                "incremental_reply_send_published_count": (
                    store.count_conversation_bundle_main_reply_egress_events(
                        parent_task_id=task_message.task_id
                    )
                ),
                "egress_message_count": len(egress_messages),
                "conversation_id": (
                    inbox_task.conversation_id if inbox_task is not None else None
                ),
                "coalesced_followup_count": store.count_inbox_followups(
                    parent_task_id=task_message.task_id
                ),
            },
            created_at=run_record.created_at,
        )
    )

    dead_lettered = False
    if run_record.result_status == "dead_letter":
        store.append_dead_letter(
            run_id=run_record.run_id,
            envelope=envelope,
            reason_codes=reason_codes,
            last_error=last_error,
            attempt_count=attempt_count,
        )
        dead_lettered = True

    activity_monitor.record_executor_finished(
        task_message=task_message,
        run_id=run_record.run_id,
        result_status=run_record.result_status,
        attempt_count=executor_launch_count or attempt_count,
        reason_codes=reason_codes,
        latency_ms=latency_ms,
    )

    error_summary = None
    if run_record.result_status in {"execution_error", "dead_letter"}:
        execution_errors = []
        if execution_payload is not None:
            raw_errors = execution_payload.get("errors")
            if isinstance(raw_errors, list):
                execution_errors = [
                    error for error in raw_errors if isinstance(error, str)
                ]
        error_summary = _build_error_summary(
            execution_errors=execution_errors,
            last_error=last_error,
        )

    return WorkerProcessResult(
        run_record=run_record,
        egress_messages=egress_messages,
        dead_lettered=dead_lettered,
        attempt_count=executor_launch_count or attempt_count,
        reason_codes=list(reason_codes),
        error_summary=error_summary,
        quota_retry_safe=quota_retry_safe,
    )


def _is_codex_quota_error(errors: list[str]) -> bool:
    return any(
        "usagelimitexceeded" in error.lower()
        or "you've hit your usage limit" in error.lower()
        for error in errors
    )


def _quota_failed_before_tools(stdout: str | None) -> bool:
    """Only replay a complete structured failed turn with no tool events."""
    if not stdout:
        return False
    failed = False
    for line in stdout.splitlines():
        try:
            event = json.loads(line)
        except ValueError, TypeError:
            return False
        if not isinstance(event, dict):
            return False
        method = event.get("method")
        params = event.get("params", {})
        if not isinstance(params, dict):
            return False
        if method in ("item/started", "item/completed"):
            item = params.get("item")
            if not isinstance(item, dict) or item.get("type") not in {
                "userMessage",
                "agentMessage",
                "reasoning",
            }:
                return False
        if method == "turn/completed":
            turn = params.get("turn", {})
            error = turn.get("error") if isinstance(turn, dict) else None
            if (
                isinstance(error, dict)
                and error.get("codexErrorInfo") == "usageLimitExceeded"
                and turn.get("status") == "failed"
            ):
                failed = True
    return failed


def build_coalesced_task_result(
    *,
    store: SQLiteStateStore,
    task_message: TaskQueueMessage,
    parent_task_id: str,
    parent_run_id: str,
) -> WorkerProcessResult:
    """Record a queued turn as completed by the parent's delivered reply."""
    created_at = datetime.now(timezone.utc)
    result = _finish_local_task(
        store=store,
        task_message=task_message,
        created_at=created_at,
        latency_ms=_latency_since_emitted(task_message, created_at),
        reason_code="coalesced_into_conversation",
        detail={
            "trace_id": task_message.trace_id,
            "attempt_count": 0,
            "executor_launch_count": 0,
            "coalesced_into_task_id": parent_task_id,
            "coalesced_into_run_id": parent_run_id,
            "egress_message_count": 1,
        },
        egress_messages=build_completion_egress_messages(task_message=task_message),
        attempt_count=0,
    )
    store.append_worker_activity(
        occurred_at=created_at,
        task_id=task_message.task_id,
        envelope_id=task_message.envelope.id,
        run_id=result.run_record.run_id,
        source=task_message.envelope.source,
        workflow="default",
        phase="task_coalesced",
        summary=f"coalesced into {parent_task_id}",
        detail={
            "parent_task_id": parent_task_id,
            "parent_run_id": parent_run_id,
            "result_status": "success",
        },
        is_internal=False,
    )
    return result


def build_recovered_delivered_task_result(
    *, store: SQLiteStateStore, task_message: TaskQueueMessage
) -> WorkerProcessResult:
    """Finish a reply-delivered inbox group after a worker restart."""
    created_at = datetime.now(timezone.utc)
    return _finish_local_task(
        store=store,
        task_message=task_message,
        created_at=created_at,
        latency_ms=_latency_since_emitted(task_message, created_at),
        reason_code="reply_delivered_before_worker_restart",
        detail={
            "trace_id": task_message.trace_id,
            "attempt_count": 0,
            "executor_launch_count": 0,
            "egress_message_count": 1,
        },
        egress_messages=build_completion_egress_messages(task_message=task_message),
        attempt_count=0,
    )


def _process_internal_heartbeat(
    *,
    store: SQLiteStateStore,
    task_message: TaskQueueMessage,
) -> WorkerProcessResult:
    worker_received_at = datetime.now(timezone.utc)
    pong = {
        "kind": "heartbeat_pong",
        "ping_emitted_at": format_utc(task_message.emitted_at),
        "worker_received_at": format_utc(worker_received_at),
    }
    return _finish_local_task(
        store=store,
        task_message=task_message,
        created_at=worker_received_at,
        latency_ms=_latency_since_emitted(task_message, worker_received_at),
        reason_code="internal_heartbeat",
        detail={
            **_local_execution_detail(task_message),
            "heartbeat": pong,
        },
        egress_messages=[
            build_task_egress(
                task_message,
                sequence=0,
                event_kind="message",
                event_suffix="internal-heartbeat",
                body=json.dumps(pong, sort_keys=True),
                emitted_at=worker_received_at,
                channel="log",
                target=INTERNAL_HEARTBEAT_TARGET,
            ),
            _internal_completion(task_message, emitted_at=worker_received_at),
        ],
    )


def _process_internal_telegram_channel_not_enabled_notice(
    *,
    store: SQLiteStateStore,
    task_message: TaskQueueMessage,
) -> WorkerProcessResult:
    emitted_at = datetime.now(timezone.utc)
    return _finish_local_task(
        store=store,
        task_message=task_message,
        created_at=emitted_at,
        latency_ms=0,
        reason_code="internal_notice",
        detail={
            **_local_execution_detail(task_message),
            "internal_notice": (
                task_message.envelope.reply_channel.metadata.get("internal_notice")
            ),
        },
        egress_messages=[
            build_task_egress(
                task_message,
                sequence=0,
                event_kind="message",
                event_suffix="telegram-channel-not-enabled",
                body=task_message.envelope.content,
                emitted_at=emitted_at,
            ),
            _internal_completion(task_message, emitted_at=emitted_at),
        ],
    )


def _process_work_item_command(
    *,
    store: SQLiteStateStore,
    task_message: TaskQueueMessage,
    command: tuple[str, str | None],
) -> WorkerProcessResult:
    assignment = store.get_work_assignment(task_id=task_message.task_id)
    if assignment is None:
        raise ValueError("model command has no work item")
    action, tier = command
    command_kind = (
        "conversation_executor_command"
        if action == "executor"
        else "explicit_finish_command"
        if action == "finish"
        else "model_command"
    )
    if action == "set" and tier is not None:
        store.set_work_model_tier(work_item_id=assignment.work_item_id, tier=tier)
    current = store.get_work_model_tier(work_item_id=assignment.work_item_id)
    description = MODELS[current] if current in MODELS else "Jev selects per task"
    body = (
        f"This work item uses {current} ({description}). "
        "Use /set high, /set low, or /set auto to change it."
    )
    if action == "finish":
        if tier is not None:
            store.set_work_explicit_finish(
                work_item_id=assignment.work_item_id, enabled=tier == "on"
            )
        enabled = store.get_work_explicit_finish(work_item_id=assignment.work_item_id)
        body = (
            f"Explicit executor termination is {'on' if enabled else 'off'} for this work item. "
            "Use /finish on or /finish off to change it. Changes apply to the next task."
        )
    if action == "executor":
        inbox_task = store.get_inbox_task(task_id=task_message.task_id)
        if inbox_task is None:
            raise ValueError("executor command has no conversation")
        if tier is not None:
            store.set_conversation_executor(
                conversation_id=inbox_task.conversation_id, backend=tier
            )
        backend = store.get_conversation_executor(
            conversation_id=inbox_task.conversation_id
        )
        body = (
            f"This conversation uses the {backend} executor. "
            "Use /executor app-server or /executor exec to change it. "
            "Changes apply to the next task."
        )
    emitted_at = datetime.now(timezone.utc)
    return _finish_local_task(
        store=store,
        task_message=task_message,
        created_at=emitted_at,
        latency_ms=0,
        reason_code=command_kind,
        detail={
            "model_tier": current,
            "explicit_finish": store.get_work_explicit_finish(
                work_item_id=assignment.work_item_id
            ),
            "command": action,
        },
        egress_messages=[
            build_task_egress(
                task_message,
                sequence=0,
                event_kind="message",
                event_suffix=command_kind,
                body=body,
                emitted_at=emitted_at,
            ),
            _internal_completion(task_message, emitted_at=emitted_at),
        ],
    )


def _process_usage_command(
    *,
    store: SQLiteStateStore,
    task_message: TaskQueueMessage,
    executor_impl: Executor,
) -> WorkerProcessResult:
    emitted_at = datetime.now(timezone.utc)
    report = cast(UsageReporter, executor_impl).usage_report()
    return _finish_local_task(
        store=store,
        task_message=task_message,
        created_at=emitted_at,
        latency_ms=0,
        reason_code="usage_command",
        detail={
            **_local_execution_detail(task_message),
            "usage_report": report.to_dict(),
        },
        egress_messages=[
            build_task_egress(
                task_message,
                sequence=0,
                event_kind="message",
                event_suffix="usage-command",
                body=format_usage_report(report, now=emitted_at),
                emitted_at=emitted_at,
            ),
            _internal_completion(task_message, emitted_at=emitted_at),
        ],
    )


def _finish_local_task(
    *,
    store: SQLiteStateStore,
    task_message: TaskQueueMessage,
    created_at: datetime,
    latency_ms: int,
    reason_code: str,
    detail: dict[str, object],
    egress_messages: list[EgressQueueMessage],
    attempt_count: int = 1,
) -> WorkerProcessResult:
    """Record a successful run for a task the worker settles without an executor."""
    run_record = _with_work_item(
        store,
        task_message,
        RunRecord(
            run_id=f"run:{task_message.task_id}:{time.time_ns()}",
            envelope_id=task_message.envelope.id,
            source=task_message.envelope.source,
            workflow="default",
            latency_ms=latency_ms,
            result_status="success",
            created_at=created_at,
        ),
    )
    store.append_run(run_record)
    store.append_audit_event(
        AuditEvent(
            run_id=run_record.run_id,
            envelope_id=run_record.envelope_id,
            source=run_record.source,
            workflow=run_record.workflow,
            result_status=run_record.result_status,
            detail={
                "task_id": task_message.task_id,
                "reason_codes": [reason_code],
                **detail,
            },
            created_at=created_at,
        )
    )
    return WorkerProcessResult(
        run_record=run_record,
        egress_messages=egress_messages,
        dead_lettered=False,
        attempt_count=attempt_count,
        reason_codes=[reason_code],
        error_summary=None,
    )


def _local_execution_detail(task_message: TaskQueueMessage) -> dict[str, object]:
    return {
        "trace_id": task_message.trace_id,
        "attempt_count": 1,
        "max_attempts": 1,
        "last_error": None,
        "last_error_stage": None,
        "execution_result": {"errors": []},
        "incremental_reply_send_published_count": 0,
        "egress_message_count": 2,
    }


def _latency_since_emitted(task_message: TaskQueueMessage, now: datetime) -> int:
    return max(int((now - task_message.emitted_at).total_seconds() * 1000), 0)


def _executor_chain(
    executor_impl: Executor,
    *,
    store: SQLiteStateStore,
    task_message: TaskQueueMessage,
    activity_monitor: WorkerActivityMonitor,
    run_id: str,
    work_item_id: str | None,
    model_tier: str,
    supervised: bool,
    on_pr_created: Callable[[str], None] | None,
) -> Executor:
    executor = executor_impl
    if work_item_id is not None:
        executor = executor.for_workspace(work_item_id=work_item_id)
    model_selector = getattr(executor, "for_model", None)
    if callable(model_selector):
        executor = cast(Executor, model_selector(model_tier))
    background_selector = getattr(executor, "for_background_task", None)
    if task_message.envelope.source == "cron" and callable(background_selector):
        executor = cast(Executor, background_selector(task_message.task_id))
    output_callback_setter = getattr(executor, "with_output_callback", None)
    if callable(output_callback_setter):
        # Exec output arrives in arbitrary chunks, so events are read by line.
        pending_stdout = [""]

        def on_output(stream: str, content: str) -> None:
            activity_monitor.record_executor_output(
                task_message=task_message, run_id=run_id, stream=stream, content=content
            )
            if on_pr_created is None or stream != "stdout":
                return
            *lines, pending_stdout[0] = (pending_stdout[0] + content).split("\n")
            for line in lines:
                pr_url = created_pr_url(line)
                if pr_url is not None:
                    on_pr_created(pr_url)

        executor = cast(Executor, output_callback_setter(on_output))
    if supervised:
        executor = SupervisedReplyRecoveryExecutor(inner=executor, store=store)
    return executor


def _with_work_item(
    store: SQLiteStateStore, task_message: TaskQueueMessage, record: RunRecord
) -> RunRecord:
    assignment = store.get_work_assignment(task_id=task_message.task_id)
    return replace(record, work_item_id=assignment.work_item_id if assignment else None)


def build_completion_egress_messages(
    *,
    task_message: TaskQueueMessage,
    visible_error_body: str | None = None,
) -> list[EgressQueueMessage]:
    emitted_at = datetime.now(timezone.utc)
    messages: list[EgressQueueMessage] = []
    if visible_error_body is not None:
        messages.append(
            build_task_egress(
                task_message,
                sequence=0,
                event_kind="message",
                event_suffix="worker-failed",
                body=visible_error_body,
                emitted_at=emitted_at,
            )
        )
    messages.append(
        build_task_egress(
            task_message,
            sequence=len(messages),
            event_kind="completion",
            event_suffix="internal",
            body="Worker completed; task closure is internal-only.",
            emitted_at=emitted_at,
            channel=INTERNAL_REPLY_CHANNEL_TYPE,
            target="task",
        )
    )
    return messages


def _internal_completion(
    task_message: TaskQueueMessage, *, emitted_at: datetime
) -> EgressQueueMessage:
    """Close a task the worker answered itself, after its one visible message."""
    return build_task_egress(
        task_message,
        sequence=1,
        event_kind="completion",
        event_suffix="internal-heartbeat",
        body="internal heartbeat completed",
        emitted_at=emitted_at,
        channel=INTERNAL_REPLY_CHANNEL_TYPE,
        target="task",
    )


def _result_status(reason_codes: list[str]) -> str:
    if "executor_reported_errors" in reason_codes:
        return "execution_error"
    if "missing_visible_reply" in reason_codes:
        return "execution_error"
    if "retry_exhausted" in reason_codes:
        return "dead_letter"
    return "success"


def _should_run_supervised_recovery(task_message: TaskQueueMessage) -> bool:
    return _requires_visible_telegram_reply(task_message)


def _requires_visible_telegram_reply(task_message: TaskQueueMessage) -> bool:
    return (
        task_message.envelope.reply_channel.type == "telegram"
        and task_message.envelope.source != "webhook"
    )


def _build_visible_error_body(
    *,
    task_message: TaskQueueMessage,
    reason_codes: list[str],
    execution_errors: list[str],
    last_error: str | None,
) -> str | None:
    if "missing_visible_reply" in reason_codes:
        return _build_missing_visible_reply_error(task_message=task_message)
    if not reason_codes:
        return None
    credit_error = _build_credit_exhausted_visible_error(
        execution_errors=execution_errors,
        last_error=last_error,
    )
    if credit_error is not None:
        return credit_error
    return "I failed to process this task. Please try again later."


def _build_missing_visible_reply_error(*, task_message: TaskQueueMessage) -> str | None:
    if not _requires_visible_telegram_reply(task_message):
        return None
    return (
        "I finished the task internally but failed to publish the Telegram reply, "
        "so this run was marked failed instead of completing silently."
    )


def _build_credit_exhausted_visible_error(
    *,
    execution_errors: list[str],
    last_error: str | None,
) -> str | None:
    candidates = [*execution_errors]
    if last_error is not None:
        candidates.append(last_error)
    for candidate in candidates:
        if _looks_like_credit_exhaustion(candidate):
            return "Codex ran out of credits or quota, so this task did not complete."
    return None


def _build_error_summary(
    *,
    execution_errors: list[str],
    last_error: str | None,
    max_length: int = 240,
) -> str:
    candidate = next(
        (
            error
            for error in execution_errors
            if isinstance(error, str) and error.strip()
        ),
        None,
    )
    if candidate is None and last_error is not None and last_error.strip():
        candidate = last_error
    if candidate is None:
        candidate = "unknown_error"
    normalized = " ".join(candidate.split())
    if len(normalized) <= max_length:
        return normalized
    return normalized[: max_length - 3].rstrip() + "..."


def _looks_like_credit_exhaustion(error: str) -> bool:
    lowered = error.lower()
    return any(
        needle in lowered
        for needle in (
            "out of credits",
            "ran out of credits",
            "insufficient credits",
            "credit balance",
            "quota",
            "usage limit",
        )
    )


__all__ = [
    "WorkerProcessResult",
    "_build_error_summary",
    "build_coalesced_task_result",
    "build_completion_egress_messages",
    "build_recovered_delivered_task_result",
    "process_task_message",
]
