# Operations

## Runtime requirements

Local development and CI use Python 3.14.x (`.python-version` and
`actions/setup-python`); `pyproject.toml` requires Python 3.14 or newer.
The worker has no third-party runtime dependencies; `uv.lock` pins the
development and CI environment. The Go handler is compiled separately
from `go/handler`. Run a compatible handler and worker together with a BBMB
broker that supports delivery receipts (CI uses v15) and configuration files
supplied to each process. Upgrade the broker before starting these clients.
There is no fallback to GUID-only deletion.

Set `db_path` to persistent storage in production. If omitted, the worker uses
`chatting-worker-state.db` in the system temporary directory; executor helper
commands receive the worker's resolved path so they use that same database.

Keep the worker and executor helper commands on the intended Python runtime.
Runtime changes replace idle supervisors; busy supervisors finish their
current task before replacement. Verify the worker and supervisor runtimes
after they drain.

The Nix worker package also supplies `chatting-work-items`,
`chatting-token-usage`, and `chatting-db-maintenance` for operators. These
commands use the packaged application regardless of the working directory.
Executor-facing `python3 -P -m app...` commands use the path injected by the
worker and do not require the operator wrappers.

## Services

| Process | Start command | Default listeners |
| --- | --- | --- |
| Broker | `bbmb-server` (provided separately) | Configured in the broker; match the app's `bbmb_address` |
| Handler | `chatting-handler --config /path/to/handler.json` | `127.0.0.1:9464` metrics/admin, `127.0.0.1:9467` egress, `127.0.0.1:9468` webhook |
| Platform | `chatting-platform --config /path/to/platform.json` | `127.0.0.1:9466` unified platform interface |
| Worker | `chatting-worker --config /path/to/worker.json` | `9465` activity UI |

Listener addresses and ports are configurable. Keep control and UI endpoints
private; expose only the intended webhook paths through an ingress proxy.

The handler's metrics/admin listener serves `/metrics`, the `/schedules`,
`/reminders` and `/personal-inbox` pages, and the `/api/schedules` and
`/api/reminders` APIs. The egress listener serves `/egress`,
`/work-items/register-pr` and `/api/personal-inbox`. It binds loopback because
it can send messages to the outside world; keep it off the metrics listener.

The optional [platform interface](platform-interface.md) combines these handler
views and worker activity in a separate private, single-operator UI. It has no
application authentication; network access control belongs to the installation.

The worker's activity UI lists work items and their runs. Active runs stream
through `/api/tasks/<task_id>/events`; raw activity JSON is at
`/activity.json`.

The handler owns every integration secret and is the only process that sends
anything externally. The worker reads no integration secrets. `gh` must be
authenticated as the handler user for GitHub comments and run lookups, and
Codex must be logged in as the worker user.

## Worker

The worker polls Codex's account rate-limit API without starting a model turn.
Its Prometheus endpoint reports `chatting_codex_quota_blocked` when the API
reports whether ordinary usage is allowed, and
`chatting_codex_quota_remaining_percent` and
`chatting_codex_quota_reset_timestamp_seconds` labelled by window length in
minutes. `chatting_codex_quota_snapshot_timestamp_seconds` is the time of the
last successful read. Missing fields are omitted rather than treated as zero;
poll failures leave the last observation in place, so alerts must check its
age. The credit balance is not a proxy for whether plan usage is available.

When Codex reports ordinary usage unavailable, the worker keeps incoming work
in BBMB and pauses model-task pickup. Internal heartbeats and
already-delivered closing work continue. A later successful quota read that
reports usage allowed resumes claims; a stale or failed read does not clear the
gate. A Codex `usageLimitExceeded` failure also closes the gate immediately.

A single failed launch with a structured quota error before tools or visible
replies can resume automatically. Ambiguous attempts, abandoned broker turns
and turns with possible side effects wait for operator review. Later turns
on that work item wait too. Live supervisors retain their claims across a
manager restart. Delivered bundles finish closing without another model call.

List reviews with `GET /api/quota-interrupted` on the worker activity server.
Check the transcript, egress and actual remote state, then POST to
`/api/quota-interrupted/<URL-encoded-task-id>/resume` or `/discard`.
Discard queues internal completion. Resume allows a new attempt when quota
and a delivery are available. A stale or still-owned action returns 409.

#### Speculative quota work

Speculative work is disabled unless `speculative_work.enabled` is true in the
worker config. Configure an explicit list of local repository paths and jobs:

The worker posts reminders to `handler_api_url` (default
`http://127.0.0.1:9464`), the handler's metrics and management listener. Set
this separately from `handler_egress_url` if that listener uses another address.

```json
{
  "speculative_work": {
    "enabled": true,
    "repositories": ["/srv/chatting/workspace/chatting"],
    "jobs": [
      {"name": "security", "prompt": "Audit this repository for a concrete security vulnerability and verify any finding.", "model_tier": "speculative_deep"},
      {"name": "efficiency", "prompt": "Find and verify a meaningful performance or resource-use improvement.", "model_tier": "speculative"},
      {"name": "cleanup", "prompt": "Find a worthwhile code and test cleanup and verify it.", "model_tier": "speculative"},
      {"name": "improvement", "prompt": "Investigate and propose a concrete improvement to this repository.", "model_tier": "speculative"}
    ]
  }
}
```

The worker starts one at a time only while idle, if a successful quota reading
less than three minutes old shows ordinary usage allowed and the seven-day reset
is in the future. It starts work when the weekly quota remaining is greater
than the percentage of the week remaining plus 10 percentage points. For
example, halfway through the week the target is 60% remaining. In the final
six hours it instead starts when more than 10% remains, as before. At a full
quota, this allows the first run after 10% of the week has elapsed. It checks
again when claiming the task and waits for a new reading after completion.
When a completely unused allowance reports a moving reset estimate, pacing
uses the earlier of that estimate and seven days after the first observed
unused reading; once usage is reported, it returns to the provider's reset
time. This observed clock survives worker restarts. Normal pending work is
claimed first; already running work is not preempted. A task can finish below
the reserve because the limit is checked between tasks. Missing or stale quota
information pauses new starts. Recent job/repository pairs rotate before
repeating. State and reminder submissions survive worker restarts.

Each task has a separate work item and is instructed to create a Telegram topic,
post its job, repository and model before starting, and report the outcome in
the same topic even when it finds nothing. These updates are sent by the agent;
an executor or Telegram failure can prevent one. A job's model tier can
be `speculative` or `speculative_deep` (defaults `gpt-6.2-sol` and
`gpt-6.2-astra` respectively); set `CHATTING_MODEL_SPECULATIVE` and
`CHATTING_MODEL_SPECULATIVE_DEEP` to change them. Existing `high` and `low`
tiers are also accepted. Repository checkouts and prompts must be configured by
the deployment, and the handler's reminders API must be reachable by the worker.

`codex_working_dir` sets the Codex subprocess cwd. `workspace_root` holds the
persistent per-work-item workspaces. The worker runs up to
`executor_pool_size` tasks at once (default two); tasks for one work item run
one at a time in arrival order. Run only one worker against a worker database.

Optional worker setting `instructions_repo` is the absolute path of a writable
local Git checkout whose `origin` is the approved instructions repository. On
work-item assignment the worker fetches its `main` branch and atomically
replaces that workspace's `AGENTS.md` with the file from the fetched commit.
Local changes to that workspace file are overwritten. The configured repository
checkout is not reset or edited, though a lock file and Git ref are maintained
in it; the worker needs network access and permission to fetch. The commit is
logged. A failed fetch or missing, empty, invalid UTF-8 or oversized file fails
the assignment rather than using an unapproved working-tree file. Leave the
setting unset to retain existing behaviour.

Configure the handler's `instructions_repository` as an exact `owner/repo` and
subscribe its signed GitHub webhook to push events. A push to that repository's
main branch records a durable refresh signal. The worker polls the handler's
loopback `/instructions/generation` endpoint, and when all executor slots are
idle it fetches the approved main once and refreshes existing workspaces. It
also reconciles on worker startup, so a missed webhook does not permanently
prevent updates. The signal is only a hint: the worker always fetches current
main rather than trusting an event's commit. Refresh waits while work is active,
and a workspace is also refreshed on assignment. When the approved revision
changes between turns, the persistent executor starts a fresh app-server process
and resumes the same thread, so Codex reloads workspace instructions while
keeping its conversation history.

### Supervisors

The worker process is a manager for one supervisor process per slot. Each
supervisor owns its executor and task bookkeeping. On startup the manager
reconnects to their Unix sockets, so running tasks and their follow-ups survive
a manager restart. Supervisors retain completion status until the manager
acknowledges it.

Supervisors live in `<absolute db_path>.supervisors`, which must be a
private, persistent directory owned by the worker user, and short enough for
Unix socket paths. Slot N uses `supervisor-N.sock`, a slot lock and a config
snapshot there. The manager discovers existing slots before
recovering abandoned inbox claims, and never reclaims work owned by a live
supervisor.

Supervisors inherit worker stdout and stderr. Their log lines include `slot=N`
in the worker service journal. When launching manually, keep the output streams
available across manager restarts. A pipe reader waiting for EOF can otherwise
wait for surviving supervisors. Existing per-slot logs from older versions
are left untouched.

Changing the pool size drains surplus slots. Config, environment or runtime
changes take effect by replacing idle supervisors; busy ones finish their
current task first. A dead or unresponsive supervisor is a failure: the manager
stops rather than replacing it or repeating uncertain work, and the slot lock
remains as evidence. Inspect its log, task state and any surviving executor
before resolving the slot by hand. Supervisor, host and whole-unit crashes are
not recovered automatically.

### systemd requirements

- `KillMode=process`, so restarting the manager does not kill supervisors and
  executors in its cgroup.
- `PrivateTmp` disabled. systemd removes a unit's private temporary directory
  when the manager stops, even though supervisors survive; their mount then
  points at a deleted directory, finish sockets disappear and new temporary
  files fail.
- `TMPDIR` set to a short, persistent, worker-owned `0700` directory (for
  example `/var/lib/worker/chatting-tmp`), created through tmpfiles without an
  age-based cleanup rule.
- With `ProtectSystem=strict`, `/tmp` and `/var/tmp` listed in
  `ReadWritePaths`, since they no longer get writable private mounts.

A busy supervisor keeps the mount namespace and environment it started with, so
changing the unit does not fix a supervisor that has already lost files. Do not
kill or requeue its executor automatically, since it may have completed side
effects; resolve the task with the operator first.

For a full shutdown, stop the manager, then drain and stop the supervisors:

```sh
python -m app.worker.supervisor --directory /path/to/worker.db.supervisors --shutdown
```

This waits for running tasks, acknowledges retained completions and stops the
slots.

A slot whose task hit an unexpected internal error stays `failed` and logs
`supervisor_slot_failed`. The other slots keep working, and the manager can
restart, but the failed slot takes no more work because its task may have been
partly done. Check what the task did, then use the full shutdown above to
release the slot. The unfinished task runs again when the manager restarts.

## Inspecting state

The handler can schedule built-in [database maintenance](database-maintenance.md)
with one configurable retention period. It cleans its own
database and issues a worker task that runs directly without Codex. Maintenance
is disabled by default; configure policy and scheduling for each installation.
The worker also provides explicit maintenance commands for one-off cleanup.
Personal inbox database/cache retention and backups have separate policies.

Run records, audit events and dead letters live in the worker database:

Malformed task queue messages are persisted in the worker database's
`invalid_broker_tasks` table before their broker leases are acknowledged. The
`worker_inbox_quarantined` error log contains the broker GUID and reason. Inspect
the row by GUID using a trusted SQLite client; the `content` column can contain
private message data and is not written to the log. Quarantine does not create a
task completion when the message cannot identify a valid task. Investigate the
producer and any affected handler task before manually deleting or replaying a
row. Quarantined rows are not automatically pruned.

```sh
sqlite3 /path/to/worker.db "select run_id, result_status, created_at from run_records order by created_at desc limit 20;"
sqlite3 /path/to/worker.db "select dead_letter_id, status, created_at from dead_letters where status = 'pending' order by created_at desc;"
```

Useful worker log lines: `worker_processed` (per-task outcome, including
`execution_error` and `dead_letter`), `worker_egress_dropped_by_handler`,
`worker_egress_delivery_deferred` and `supervisor_task_failed`.
## SQLite size metrics

The handler exposes SQLite file metrics on its existing `/metrics` listener.
The worker exposes `/metrics` on its activity HTTP listener (default port 9465).
Configure Prometheus to scrape both processes. No new listener or credentials
are needed; apply the same network access controls as for their existing pages.

`chatting_sqlite_file_size_bytes{component="handler|worker",file="database|wal|shm"}`
is the apparent size of each process's configured SQLite database and sidecars.
Absent WAL/SHM files report zero. Other stat failures omit the size sample and
set `chatting_sqlite_file_stat_success` to zero for that file; success is one.
The main database being absent is a failure, rather than a zero-byte database.
Collection only stats files: it does not open SQLite, run queries or lock writers.
These gauges exclude attachments, backups, other databases and free filesystem
space. Database sizes include reusable pages and do not measure live row bytes.

For total apparent bytes, use `sum by (instance, component) (chatting_sqlite_file_size_bytes)`;
divide by `1024^2` for MiB. Alert on `chatting_sqlite_file_stat_success == 0`
alongside the usual Prometheus `up` check. File samples are collected separately,
so a concurrent checkpoint can change the files between measurements.

## Connection health in the platform UI

The header's handler and worker API indicators report API reachability. Telegram
has a separate polling indicator. Failed or stalled polling produces a warning
on every page and an entry under Overview's Needs attention; System shows the
latest error code, last poll, last successful poll and failed-poll count.
An empty successful poll counts as healthy, and retry backoff does not clear a
failed state. A successful executor run does not confirm reply delivery.

The handler exports these Telegram gauges with the
`chatting_message_handler_telegram_` prefix: `enabled`, `poll_failed`,
`poll_error_code`, `last_poll_timestamp_seconds` and
`last_success_timestamp_seconds`, plus the `poll_failures_total` counter.
Error codes are numeric; no bot credentials or upstream response bodies are
exposed. Disabled connectors, startup and missing health metrics are distinct
from a successful connection.

Recent dropped egress events also produce a delivery warning. The count is
cumulative since handler startup; the warning stays visible for 24 hours after
the most recent drop, even after polling recovers. The timestamp is exported as
`chatting_message_handler_egress_last_dropped_timestamp_seconds`.
Older handlers without that timestamp show a warning whenever their dropped
count is nonzero. These counters reset on process restart and are not a durable
delivery ledger.
