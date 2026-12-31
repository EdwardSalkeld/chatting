# BBMB Message Flow

This document describes the runtime conversation between `message-handler`, `worker`, and
`bbmb-server`.

Use it as the source of truth for:
- which BBMB queues exist
- what payloads go over those queues
- which config keys change the flow
- what to keep simple when adding new ingress or egress paths

## Topology

- `message-handler` owns ingress polling, ingress idempotency, work item routing, strict egress
  validation, and real-world dispatch (`email`, `telegram`, `telegram_reaction`, `github`, `log`)
- `worker` owns executor calls, retries, dead-lettering, egress publication, and Telegram
  conversation history
- `bbmb-server` owns the durable backlog and delivery leases

## Files

The handler and worker can run as different users, so they share no folders.
Attachments travel through BBMB's file store, and messages carry only a
`bbmb://<id>` URI. Files can be up to 64 MB. Fetching one leaves it in place, so
retries work. BBMB deletes it when its `--file-ttl` runs out, 14 days by default.

- **Inbound:** connectors return downloaded bytes. The handler stores them once it
  has checked that the event is new, just before publishing the task. The worker
  copies them to `.chatting-attachments` in the work item's workspace before it
  records the task, so the agent and later history see an ordinary local path.
  These copies stay for as long as the workspace does.
- **Outbound:** `app.main_reply` stores the agent's file and sends its URI in the
  egress request. The handler fetches it from BBMB and never opens a path it is
  given.
- **Handler APIs** return `bbmb://` URIs. `python3 -P -m app.main_fetch_file <uri> <path>`
  saves one.

If a file has expired before the worker picks up its task, the task still runs
with a note in its content. Keep `--file-ttl` longer than work can wait in a
queue. Tasks queued by older handlers with `file://` attachments still work
while those files remain readable by the worker.

## Delivery ownership

Use BBMB v22 or later with a persistent database. Default asynchronous writes
survive broker restarts. Host power loss can lose recent writes or damage
the database. BBMB offers optional `--sync` for stronger durability.
One manager owns the worker database and its supervisor pool. Independent worker
databases consuming the same queue are unsupported. The worker uses pickup 0x05
and delete 0x06. A receipt belongs to one delivery of one GUID. Duplicate
publishes can have different GUIDs and the same application task ID.

The handler publishes each ordinary task to `chatting.tasks.v2.<work_item_id>`.
The suffix is the opaque assignment, so events from different connectors for
the same work item share a FIFO. Once per second the manager discovers
available queues with one `ListAvailableQueues("chatting.tasks.")` call (0x07).
It skips items pending review and rotates through the remaining names,
reserving one new item per free executor slot. A full pool can still collect
one follow-up per active item per pass, up to eight waiting turns per item.
This lets an ongoing conversation keep its slot. An empty pickup after
discovery is harmless. Global quota pauses stop ordinary discovery and
pickup. The worker checks availability of the exact heartbeat queue separately, even
during quota pauses. An idle poll skips the SQLite pickup guard. A heartbeat
arriving after discovery waits for the next pass. When available, it uses the
same guarded pickup as before.

Before pickup, SQLite retries a busy writer for up to one second, matching
the collector poll interval. If the guard still cannot be reserved, the
collector logs `worker_inbox_pickup_busy`, stops that pass and checks the queues
again after the usual one-second pause. This bounds waiting across all queues
when the writer stays busy. Guard and delivery deadlines start after lock
acquisition. The retry never repeats a broker request.

SQLite retains the execution journal, conversation assignments, attachment
references and receipts across manager restarts. A new task can start, enter triage or attach to a turn
only with a live delivery. The journal alone cannot start expired broker work.
Older rows already acknowledged by a previous worker drain in their original
order. A pickup with an unknown outcome temporarily stops intake on that queue
through the possible lease deadline, including time for network delay and expiry
scanning. This prevents a later turn passing a hidden head message.

BBMB returns expired messages to their FIFO positions. There is no renewal.
An executor can outlive a receipt. The SQLite claim still excludes another
executor and redelivery replaces the receipt without restarting the turn.
Only a committed completion with its egress outbox, suppression, reviewed
discard or durable quarantine permits deletion. A stale delete cannot delete a
new delivery. A lost response can cause another delivery and the completed task
ID prevents another execution. Keep the journal when restarting or upgrading.

The GitHub receiver commits filtering and its source event in one transaction
before returning success. This source outbox bridges webhook acceptance and
publication. The handler records routing and local files before publish, then
marks the source seen and advances its checkpoint after confirmation. Retrying
an uncertain publish reuses the envelope and task IDs. Mail ingestion similarly
commits mail before advancing its mailbox cursor. Neither a model call nor a
remote effect can be committed atomically with BBMB, so a retry can occasionally
repeat one. See [quota recovery](operations.md)
and the egress protocol below.

### Upgrade and rollback

1. Upgrade the broker first, keeping its existing database and both SQLite databases. Check broker queue
   depths and reconcile any missing pre-persistence mail results before cutover.
   Allow the old handler to finish outstanding mail, ledger and digest jobs
   while the old worker is running. Pause sources before the final drain.
2. Stop the old handler. Let old supervisors finish and drain egress. Wait out
   any unknown outstanding broker leases. Resolve partially executed work
   before switching binaries. Existing staged rows need no bulk republish.
3. Start the new worker first. It can drain legacy `chatting.tasks.v1` messages.
   Verify the shared queue is empty, including leased messages, before starting
   the new handler. Avoid overlapping old and new producers. Confirm heartbeats, completion
   and queue depths. For rollback pause ingress again and drain all queues,
   including heartbeats, mail results and egress with the
   new worker. Stop both, keep the same databases and start the previous pair.
   Defer rollback while quota prevents draining. The previous worker cannot
   enforce live receipts and discards interrupted turns.

Monitor `bbmb_queue_messages_total` and `bbmb_queue_messages_available` by
queue alongside `chatting_oldest_open_task_seconds` (ingress through completion,
including active work), `chatting_codex_quota_blocked` and
`chatting_codex_quota_interrupted_tasks`. Check `worker_ack_failed` and
`worker_inbox_collection_failed` for receipt and pickup failures.

## Queues

Egress does not use BBMB — see [Egress transport](#egress-transport).

| Queue | Producer | Consumer | Purpose |
| --- | --- | --- | --- |
| `chatting.heartbeats.v1` | `message-handler` | `worker` | Internal pings during quota pauses |
| `chatting.tasks.v2.<work_item_id>` | `message-handler` | `worker` | Normalized `chatting.task.v1` payloads per work item |
| `chatting.tasks.v1` | previous handler | `worker` | Upgrade drain only |
| `chatting.personal-inbox.tasks.v1` | `message-handler` | `worker` | Classification, ledger and digest requests |
| `chatting.personal-inbox.results.v1` | `worker` | `message-handler` | Classification results |
| `chatting.personal-inbox.invalid.v1` | both | nobody (inspect by hand) | Invalid personal inbox tasks and results |

The personal inbox queues are described in [Personal inbox triage](connectors/personal-inbox.md).
Personal mail uses dedicated queues.

Important details:
- Queue names are hardcoded.
- There is no separate BBMB retry queue, dead-letter queue, or approval queue.
- Retries, dead letters, ingress dedupe state, the task ledger, and the worker egress outbox all
  live in SQLite, not in BBMB.

### Egress transport

Egress does not flow over BBMB. Every egress message — the executor's visible replies via
`app.main_reply` and the worker's own `completion`/sequenced events — is POSTed to the handler's
synchronous egress endpoint (`handler_egress_url`, default `http://127.0.0.1:9467/egress`), and the
delivery outcome is returned in the HTTP status. The `chatting.egress.v2` payload contract is
unchanged; only the transport moved from a queue to a request/response call so the sender learns
whether the send landed. The endpoint always binds loopback, independent of the metrics bind,
since it can send messages to the outside world.

## End-To-End Flow

### 1. Ingress enters message-handler

A connector returns a normalized `TaskEnvelope`.

Examples:
- IMAP email
- Telegram update
- schedule or reminder trigger
- GitHub webhook delivery
- internal heartbeat ping

`message-handler` then:
- skips the envelope if `(source, dedupe_key)` has already been seen
- assigns the task to a work item: a registered pull request's work item for GitHub events,
  otherwise one per Telegram chat and topic for anything that replies there (messages,
  reminders, schedules), otherwise one per reply route (sender, schedule log, GitHub issue)
- wraps the envelope in a `TaskQueueMessage`
- records the task in the message-handler ledger so future egress can be matched back to a known
  ingress task
- publishes to the ordinary or heartbeat queue and checkpoints after confirmation

### 2. Worker consumes the task

`worker` picks one payload from a work item queue, parses `chatting.task.v1`, executes it,
persists run and audit records, and always emits exactly one terminal
`event_kind="completion"` egress message.

Worker behavior:
- the executor returns only completion metadata, actions, config updates, and errors
- the executor must publish any visible reply itself with
  `python3 -P -m app.main_reply --spec-file <path>`, writing the reply as a JSON file so the body
  never passes through the shell
- terminal task closure uses `event_kind="completion"` and is internal-only
- worker-side `app.main_reply` submits unsequenced `event_kind="incremental"` messages for both
  intermediate acknowledgements and final user-visible replies
- the worker emits only the completion event for normal task processing
- heartbeat tasks skip the normal executor path and emit a log pong followed by completion

Egress does not use BBMB at all. Every egress message — the executor's visible replies via
`app.main_reply`, and the worker's own `completion`/sequenced events — is POSTed to the handler's
synchronous egress endpoint (`handler_egress_url`, default `http://127.0.0.1:9467/egress`) and the
delivery outcome comes straight back: HTTP 200 for a dispatched/completed message, 202 for a
sequenced event staged pending an earlier one, 422 when the handler drops it (bad payload, unknown
task, disallowed channel, dispatch failure such as a missing attachment), 503 when the send should be
retried. `app.main_reply` maps this to an exit code (0 delivered, 1 dropped, 3 transient, 4
same-conversation follow-ups claimed and the drafted content withheld) so the
executor learns immediately whether a reply landed instead of publishing fire-and-forget.
A timeout or dropped connection after the request was sent is also transient, but the handler may
already have delivered the reply. The exit-3 output therefore carries `retry_event_id`: a resend
with that `event_id` in its spec is deduped by the handler, whereas a resend without it gets a fresh
id and may send the reply twice.

A send that certainly never reached Telegram or the mail server (no connection, rate limited, or an
explicit temporary refusal) returns 503 for up to an hour after the event was emitted, then becomes
a normal 422 drop. The handler waits 15 seconds before trying that channel again and answers other
submissions with 503 meanwhile. A failure after the message was handed over is still a drop, because
retrying it could send it twice. So is any GitHub failure, since `gh` does not say which it was.

The worker still writes each of its own egress events to the SQLite egress outbox first, as a
write-ahead log: on a 2xx the row is acked; a 422 is logged loudly and acked (a permanent drop is an
error, not something to retry forever); anything else leaves the row pending and it is replayed on a
later loop or after restart. Crucially the task-queue message is acked once processing completes
regardless of egress delivery — a transient egress failure never re-runs the executor, it just
defers the reply to the outbox replay.

### 3. Message-handler dispatches egress

The handler receives each egress POST on its egress endpoint and then:
- validates `message_type == "chatting.egress.v2"`
- validates that the task exists in the ingress ledger
- drops unknown-task egress
- drops egress for tasks that are already completed
- drops disallowed egress channels, except for the internal heartbeat log pong and internal
  completion events
- dispatches unsequenced incrementals immediately
- stages sequenced events by `event_id` and `sequence`
- dispatches staged events in order
- records dispatched event ids so duplicate egress is ignored safely
- applies completion after all earlier sequenced visible messages and then rejects future egress for
  that task

This is the strict boundary: the worker can suggest output, but only the
message-handler can dispatch it to external systems or close the task internally.

## Worked Example

### Example task on a work item queue

An IMAP message from `alice@example.com` turns into a `chatting.task.v1` payload like this:

```json
{
  "schema_version": "1.0",
  "message_type": "chatting.task.v1",
  "trace_id": "trace:email:101",
  "task_id": "task:email:101",
  "emitted_at": "2026-03-09T10:00:02Z",
  "envelope": {
    "schema_version": "1.0",
    "id": "email:101",
    "source": "email",
    "received_at": "2026-03-09T10:00:00Z",
    "actor": "alice@example.com",
    "content": "Subject: Please summarize\n\nSummarize the overnight logs.",
    "attachments": [],
    "context_refs": ["repo:/opt/chatting"],
    "prompt_context": {
      "global_instructions": ["Keep replies brief and practical."],
      "source_instructions": [],
      "reply_channel_instructions": ["Use concise professional email tone and include a useful subject line."],
      "task_instructions": [],
      "assembled_instructions": [
        "Keep replies brief and practical.",
        "Use concise professional email tone and include a useful subject line."
      ]
    },
    "reply_channel": {
      "type": "email",
      "target": "alice@example.com"
    },
    "dedupe_key": "email:101"
  }
}
```

### Example reply

The transport field `reply_channel` is retained for compatibility and preserves
the incoming event's channel. It is exposed to the agent as `event_channel`.
The optional `conversation_channels` list carries associated conversation
addresses and labels, exposed as `associated_conversations`. These are context,
not a destination selection. Workspace ownership does not overwrite either the
event or an explicitly chosen outbound destination.

If the worker decides to send one email reply, it POSTs a `chatting.egress.v2` payload
to the egress endpoint like this:

```json
{
  "schema_version": "1.0",
  "message_type": "chatting.egress.v2",
  "task_id": "task:email:101",
  "envelope_id": "email:101",
  "trace_id": "trace:email:101",
  "event_id": "evt:task:email:101:0:message",
  "sequence": 0,
  "event_kind": "message",
  "emitted_at": "2026-03-09T10:00:04Z",
  "message": {
    "channel": "email",
    "target": "alice@example.com",
    "body": "Overnight summary: no failures, 2 warnings, deploy finished cleanly."
  }
}
```

The worker then emits a second sequenced payload to close the task:

```json
{
  "schema_version": "1.0",
  "message_type": "chatting.egress.v2",
  "task_id": "task:email:101",
  "envelope_id": "email:101",
  "trace_id": "trace:email:101",
  "event_id": "evt:task:email:101:1:completion",
  "sequence": 1,
  "event_kind": "completion",
  "emitted_at": "2026-03-09T10:00:04Z",
  "message": {
    "channel": "internal",
    "target": "task",
    "body": "Worker completed; task closure is internal-only."
  }
}
```

Then `message-handler`:
- verifies `task:email:101` is in the ledger
- verifies `email` is allowed by `allowed_egress_channels`
- dispatches through the configured SMTP sender
- records both event ids as dispatched so replay or duplicate delivery is harmless
- marks the task complete only when the completion event is applied

## Internal Heartbeat

Each message-handler loop also emits one internal heartbeat task.

Flow:
- `message-handler` creates an internal `TaskEnvelope`
- it publishes that envelope to `chatting.heartbeats.v1`
- `worker` turns it into a log-based pong POSTed to the egress endpoint, then emits completion
- `message-handler` accepts and logs that pong even if `log` is not otherwise allowlisted
- `message-handler` closes the heartbeat task when the completion event arrives

This gives a built-in round-trip signal for the handler -> BBMB -> worker -> egress endpoint ->
handler path.

## Config That Changes The Flow

Set these values in the handler and worker configuration files for each installation.

A key that a process does not recognise is ignored and logged as an error at startup
(`handler_config_unknown_keys`, `worker_config_unknown_keys`), so a config written for a different
release still starts the service. A mistyped key therefore leaves its setting at the default: check
the startup log after changing a config. The nested `personal_inbox` block is stricter and still
rejects unknown keys.

### Shared

- `bbmb_address`: must match on `message-handler` and `worker`. Use bracketed IPv6 addresses, for example `[::1]:9876`.

### Message-handler

- `poll_interval_seconds`: how often connectors are polled.
- `allowed_egress_channels`: the main control over what the worker can cause externally. The
  heartbeat pong on `log` and internal completion events are the only exceptions. An allowed
  channel with no sender configured is logged at startup (`handler_egress_channels_unconfigured`)
  and sends to it are dropped with reason `channel_not_configured`.
  Omitting the setting uses the default channel list; an explicitly empty list or an unknown
  channel is rejected at startup. SMTP implicit SSL and STARTTLS cannot both be enabled.
- `egress_http_port`: the loopback egress endpoint's port (default `9467`).
- `metrics_host`, `metrics_port`: the metrics/admin listener.
- `context_refs`: default context refs for ingress tasks.
- Connector settings are listed on each [connector page](connectors/README.md).

Prompt guidance is inspectable in the task payload under `envelope.prompt_context`. Schedules and
reminders carry their own `prompt_context`; reminders also add a fixed source instruction.

### Worker

- `poll_timeout_seconds`: visibility timeout (minimum 20 seconds) for ordinary task deliveries.
  The collector long-polls for one second.
- `sleep_seconds`: delay between passes of the worker's main loop (default `1`).
- `max_attempts`: retry budget before the task becomes a dead letter.
- `codex_command`, `codex_working_dir`: shape the executor subprocess.
- `workspace_root`, `executor_pool_size`: see [Operations](operations.md#worker).
- `handler_egress_url`: the handler's egress endpoint.

## Recommendations

- Route ordinary connectors through the assigned work item queue. Keep
  credentials and user-facing identifiers out of queue names and metrics.
- Keep all integration secrets and real-world dispatch in `message-handler`; keep `worker` focused
  on execution and policy.
- Prefer one canonical `TaskEnvelope` shape per source and normalize aggressively at the edge.
- Treat `allowed_egress_channels` as the policy boundary for external side effects.
- Prefer `chatting.egress.v2` for any new worker output. It supports ordering and dedupe explicitly.
- Use SQLite state, not more BBMB queues, for retries, outbox replay, checkpoints, and dedupe.
- Keep internal operational traffic, like heartbeat pong, on `log` or another non-user-facing
  channel unless there is a strong reason to expose it externally.
