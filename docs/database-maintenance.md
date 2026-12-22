# Worker diagnostic maintenance

The activity event log is the stored executor transcript, for both live and
completed runs. Audit events retain the outcome, errors, attempts, model choice
and task links, without another stdout/stderr copy. The full execution result
remains available in memory to recovery logic. App-server request journals are
separate files used for retry safety. Only scheduled worker maintenance
compacts them.

## Executor output

Each worker database has a sibling directory named `<database>.transcripts`.
Keep it on a local filesystem with advisory locking and back it up together
with the database. Take a consistent snapshot or stop the worker first.
The directory is created with mode 0700 and files with 0600. Treat these
files as sensitive. The filename is the SHA-256 of the run ID plus `.jsonl`.

The worker appends one JSON object per stdout or stderr chunk. It locks the
run file, removes any incomplete final line and syncs the new line before
publishing its offset, length and checksum in SQLite. The activity ID orders
chunks across streams. Token accounting commits with the activity row.
A crash before commit can leave a complete line without a reference.
Readers skip it and retention removes it with the rest of the file.

A file write error logs the failure and falls back to inline SQLite for
that chunk. If SQLite also runs out of space, its error propagates. Missing
or damaged output produces a visible placeholder and a service journal error.
Token replay cannot reconstruct missing output. Already recorded usage survives.

Set `CHATTING_INLINE_TRANSCRIPTS=1` and restart the worker to write new
output inline. Both formats remain readable. For a binary rollback use a
release that understands file references. Older binaries cannot display them.
Leave existing inline history to expire normally.

The diagnostic retention period applies from completion. Interrupted runs
can expire once their inbox task has completed and aged out of the window.
Maintenance unlinks a file only after its last activity row has expired.
A failed unlink leaves the file registered for the next cleanup. SQLite
file size metrics exclude transcript files and SQLite can reuse freed pages
without shrinking the database.

## Recovery journals

New completed app-server journals record the task ID alongside the result.
After inbox cleanup, the worker checks idle session directories under
`<database>.sessions`. A journal must be older than the retention window
and match a completed task whose inbox payload has already been cleared.
A live session owner, migration lock or pending request defers cleanup.
The worker never waits for the session locks or takes a SQLite write lock
to rewrite a journal.

The worker atomically replaces each eligible result with a cached outcome
that omits stdout and stderr. A duplicate request still receives the outcome
without executing the turn. The scheduled count `journal_outputs` reports
the number of rewritten journals. Older results without task IDs, submitted
requests and uncertain outcomes remain in place. A file timestamp alone
cannot establish that work has finished.

## Scheduled maintenance

Set a cron expression in the handler configuration to enable built-in maintenance:

```json
{
  "maintenance_cron": "0 4 * * *",
  "retention_days": 14
}
```

Omitting `maintenance_cron` or setting it to `null` disables maintenance. A supplied
expression must be valid; an empty string or malformed cron fails startup.
`retention_days` defaults to 14 and must be a positive integer.

The cron expression uses the server/process timezone (`TZ` or `/etc/localtime`),
including its daylight saving rules. Timezone is a global server setting, with no
maintenance-specific override. The example runs at 04:00 server local time.
The existing cron connector determines due times; no external timer or model is involved.
On restart it schedules from the current time, using the same semantics as other
cron jobs rather than replaying missed days.

At the scheduled time the handler prunes its own database using its state-store
code, then publishes a built-in internal maintenance task with the configured
retention policy. The worker recognizes that task before executor selection and
uses its own configured database, without launching Codex. The handler never
opens the worker database. Paths and policy are configuration; schema knowledge
and all cleanup SQL belong to this repository.

One retention window applies to run/audit/activity diagnostics, acknowledged
outbox entries, completed inbox payloads and handler delivery/deduplication history. Worker maintenance
expires old diagnostics and deletes
acknowledged outbox entries whose last update is older than that window.
Unacknowledged sends, unfinished inbox work and active handler task-ledger
entries are protected regardless of age. The handler's optional legacy
diagnostic tables are handled when present; a fresh Go handler database works too.
The worker also compacts completed inbox rows older than the window from
their last update, including existing rows. The `worker_inbox` count reports
how many payloads were cleared. Each task ID and completion record stays
in place so broker redelivery can be acknowledged without executing again.
The original queued message is irrecoverable from that row. The JSON field
keeps only the message ID for reactions when available, otherwise `{}`.
A lease, outstanding receipt, unacknowledged send or unfinished parent or
child protects the payload. Conversation history, routing, schedules and
token accounting have independent lifetimes.

Each worker phase searches for expired rows in rowid order without holding
the writer lock. It takes the lock only for a nonempty candidate batch and
rechecks age, task state and any delivery conditions before writing. A row
that becomes eligible after the scan passes it can wait until the next run.
A phase with nothing to change takes no writer lock.

Cleanup counts and failures are logged by each process. A failed handler cleanup
is retried on the next ingress poll without stopping normal polling. Worker task
failures use the ordinary supervisor failure reporting; the next scheduled task
can safely repeat maintenance. Broker delivery, task IDs and deduplication use
the normal internal task path.

## Diagnosing handler cleanup

Each completed handler phase logs `handler_maintenance_phase` with its table,
row count and elapsed duration across all batches. For `idempotency_keys`,
each batch reads the open tasks’ source and deduplication key once into a
temporary lookup. The next batch refreshes that lookup so newly opened tasks
remain protected. The duration includes database waits and processing time.

## Diagnosing worker contention

Scheduled worker cleanup runs in a supervisor. Look for
`worker_maintenance_phase` in the worker service journal or worker stderr.
The `slot` field identifies the supervisor.
Each phase emits one summary after releasing its last transaction. The phase
names match the existing `worker_database_maintenance` cleanup counts.

- `elapsed_ms` covers the whole phase. `batches` counts successful acquisitions,
  including batches cleared by the recheck or subsequently rolled back.
- `wait_ms` and `max_wait_ms` measure total and longest time spent in
  `BEGIN IMMEDIATE`, including unsuccessful attempts.
- `hold_ms` and `max_hold_ms` measure total and longest time from acquisition
  through commit or rollback. These are wall-duration estimates of writer
  occupancy. Compare `longest_start` (UTC) and `max_hold_ms` with the time of
  a competing operation. A dash means no hold was measured.
- `status` is `ok` or the SQLite error name or exception type. A failed phase
  still reports timings and propagates the error.

## Measure inbox payloads

```sh
chatting-db-maintenance inspect-inbox --db /path/to/worker.db --retention-days 14
```

This optional read-only scan reports row counts and serialized payload bytes
by category, omitting empty groups. It prints no message content or identifiers.
`heartbeat` and `other` are completed candidates older than the UTC cutoff.
`protected` includes recent or unfinished tasks, outstanding receipts, pending
sends, leases, unresolved parent or child work and already compacted rows. The result estimates payload
volume only. It neither changes retention nor predicts physical disk savings.
Run it outside peak traffic because the read snapshot can delay WAL recycling.

## Explicit maintenance commands

Run these commands as the database's owning user when a one-off cleanup is useful.
Both commands require an existing worker database and use small transactions with
a 60-second SQLite busy timeout. Each committed batch is restartable; repeated
runs are safe. JSON output reports the number of rows changed per operation.

To remove historical duplicate transcript fields, while retaining all other
audit metadata and the activity transcript:

```sh
chatting-db-maintenance strip-audit-transcripts --db /path/to/worker.db
```

To delete run records, audit events and activity events older than a configurable
number of days (default 14):

```sh
chatting-db-maintenance prune-worker --db /path/to/worker.db --retention-days 14
```

The cutoff is calculated in UTC when the command starts; rows exactly at the
cutoff remain. Inbox tasks in any state other than `completed` protect their
diagnostics, including pending, attached, active and closing work. Run records
are terminal outcomes; their audit task links are consulted before deletion.
Unfinished inbox state is rechecked within each deletion transaction.

These two explicit commands only modify diagnostics. Scheduled maintenance also
prunes acknowledged outbox history and compacts completed inbox payloads. Conversation
history, work item/routing state and token usage
are preserved, as are external actions such as comments and pull requests.
Dead letters expire with their run diagnostics, using the same retention window
and protection for unfinished inbox tasks. Previously orphaned dead letters
older than the cutoff are also pruned.

Scheduled maintenance no longer scans audit history for duplicate transcripts.
If upgrading from a writer that stored stdout or stderr in audit records, wait
for older supervisors to finish, then run the strip command once. A successful
scheduled cleanup on the previous version after those writers finished also
covers this step. The explicit command still reports `audit_transcripts_removed`,
which no longer appears in scheduled cleanup counts.

Use `--batch-size` to adjust the default 100 rows per transaction; it and the
retention period must be positive integers.

Deleting data frees SQLite pages for reuse. It does not automatically shrink the
database file; compaction is a separate operational decision.
