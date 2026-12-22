# What Chatting keeps

Use [scheduled maintenance](database-maintenance.md) for diagnostics. The
configured window applies to the rows listed below, with a strict cutoff.
At the boundary a row survives until the next pass. Changing the window
does not shorten the lifetime of the other stores.

## Worker

| Data | Lifetime and reason |
| --- | --- |
| `run_records`, `audit_events`, `dead_letters`, `worker_activity_events`, `transcript_files` and JSONL | Diagnostic window. Protect unfinished inbox work. File-backed runs wait for completion and removal of the last reference. |
| `egress_outbox` | Keep unsent and unacknowledged messages. Expire acknowledged rows after the window from their last update, protecting unfinished tasks. |
| `worker_inbox` | Scheduled maintenance clears the envelope after the diagnostic window from completion once delivery and related work have settled. Keep the message ID for reactions. The task ID and completed state prevent re-execution on redelivery. Follow-up links preserve conversation order. |
| `task_deliveries`, `pickup_guard` | Keep receipts until broker resolution. A guard protects uncertain pickup until its deadline. A later pickup can replace it. |
| `invalid_broker_tasks` | Manual quarantine. Verify the poison message and its disposition before clearing a GUID. |
| `conversation_routes`, `conversation_executors`, `work_items`, `work_item_events`, `work_item_session_aliases`, `worker_schema_migrations` | Durable identity, preferences and migration state. A later event can resume a dormant item. |
| `worker_telegram_history` | No expiry. Stores text and attachment metadata for reply anchors and context. A bounded read does not bound storage. |
| `model_token_usage`, `personal_model_calls` | Retain for usage planning. Accounting survives transcript expiry. |
| `model_usage_context` | Temporary attempt and model selection. Drop on task finish. Replay uses a separate temporary table. Older or interrupted attempts can still leave rows. |
| `codex_quota_snapshot`, `codex_quota_gate`, `speculative_unused_week`, `speculative_control` | Singletons for restart and pacing. Prometheus stores time series for remaining percentage, reset times, snapshot age via its timestamp, blocking and interrupted tasks. |
| `codex_quota_retries`, `speculative_runs` | Retry counters and job rotation history currently accumulate. Keep the exact speculative request while submission is uncertain. Clear its body when the handler returns the reminder identity. |
| App-server session directories | Thread identity and pending requests protect continuity and uncertain calls. Completed request journals also contain stdout and stderr for retry. They have no automatic expiry. Never remove a submitted request on age alone. |
| Notification triage and personal worker databases | `decisions`, `comments`, `classifications` and `ledger_attempts` have independent lifetimes. Preserve retry limits and decisions until the corresponding work is settled. |

## Handler

| Data | Lifetime and reason |
| --- | --- |
| `schedules`, `reminders` | Durable definitions, revisions and dispatch state. Preserve through restarts and idempotent retries. |
| `task_ledger`, `egress_sequence_state`, `staged_egress_events` | Keep through terminal delivery. An old open task needs reconciliation before removal. |
| `completed_task_ledger`, `dispatched_event_ids`, `idempotency_keys` | Diagnostic window with open-task guards. Optional legacy `dispatched_events`, `audit_events` and `run_records` expire when present. |
| `github_webhook_held`, `github_webhook_hold_outcomes` | Expire unresolved holds after the window. Keep the outcome for another window from resolution. |
| `github_webhook_pending`, `github_webhook_observed_runs`, `github_webhook_watches`, `github_webhook_workflows` | Pending batches drain on processing. Watch and observation state support later event matching and deduplication. No general age sweep. |
| `work_items`, `work_item_routes`, `work_item_telegram_topics`, `work_item_artifacts`, `task_assignments`, `telegram_chat_registry`, `instructions_updates` | Persistent routing, topic ownership, task identity and configuration generation. |
| `telegram_attachment_ledger` and files | Separate file cleanup uses eligibility time or maximum age with an open-task guard. Deletion markers remain. |
| `secret_requests` and secret files | Links expire after 24 hours. Saved files need explicit removal after use. See [secrets](secrets.md). |
| Personal inbox | `inbox_meta`, `inbox_messages`, `inbox_effects`, `inbox_digests` and `inbox_ledger_refs` live in a separate database. Effects and references prevent duplicate actions. |

## Sizing and next decisions

At one heartbeat per minute, a 14-day window retains about 20,160 heartbeat
envelopes plus work waiting for cleanup. Compact task IDs continue to accumulate. Compare completed inbox bytes by source
with the JSONL directory and session journals separately. SQLite file size
includes reusable pages and excludes both file stores. Check the same
interval before and after cleanup. Keep the current diagnostic window until
there is evidence for separate summary and transcript windows.

Completed request journals are the next candidates for compaction. An old journal without a verifiable task link cannot safely be
classified by file age. Keep the explicit legacy audit command available
for old databases without scanning them on every scheduled pass.
