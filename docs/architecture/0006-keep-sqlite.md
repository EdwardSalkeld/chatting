# 0006: Keep SQLite for single-host state

## Status
Accepted

## Decision

Keep separate local SQLite databases for the handler and worker. Use WAL and short
transactions. The worker manager and detached supervisors can all write, but only
one writer at a time can hold the lock on a given database. Keep network calls,
file cleanup and expensive scans outside that critical section. Idle polling and
heartbeats with no work to renew should leave the writer free.

Keep schedules, task identities, routing, claims, pending deliveries and token
accounting durable. A claim needs an immediate, atomic answer before execution.
Keep the [delivery protocol](../bbmb-message-flow.md) and its recovery records
intact across restarts. Use Prometheus for quota trends.

Treat diagnostic content as temporary. Store transcript bytes in per-run files
with ordered references in SQLite. Each chunk still needs a database write.
Clear eligible completed inbox payloads after 14 days while preserving receipts.
Protect unfinished work and pending deliveries. Follow the [retention rules](../data-retention.md)
for recovery journals and other files.

## Evidence

The original lock failure occurred before pickup. The writer responsible was
unknown. [Maintenance](../database-maintenance.md) could hold a write lock for
6.412 seconds in one activity batch, longer than the five-second wait budget.
After moving expensive work outside the transaction, the longest activity holds
on two successive nights were 67 and 73 ms. The initial inbox cleanup cleared
144,296 payloads in 11 seconds across 1,443 transactions. Its longest hold was
66 ms. Total job duration alone would have hidden the improvement.

Local checks compared the worker before phase 1 with the worker after phase 4.

| Check | Before | After |
| --- | ---: | ---: |
| Write transactions per 100 empty claim and speculative tick pairs | 200 | 0 |
| Write transactions per 100 serial stage, claim and finish cycles | 300 | 300 |
| Median staging to handler completion record | 701 ms | 748 ms |

The delivery sample used five cold starts per version, each with a reminder and
a scheduled task, real BBMB and handler binaries, and a fake executor. It ends
at the handler ledger. Ten observations per version cannot establish a change
in user-visible latency.

At the tested peak of two executor slots, independent work overlapped and work
for the same item stayed serial. Supervisors survived a manager restart. A
competing writer held through the pickup timeout deferred pickup without taking
a broker lease. After release the task was leased and acknowledged once.
Higher concurrency and loss of the whole host remain untested.

The main worker database stayed near 961 MiB across three daily samples.
SQLite reuses freed pages. The file size excludes the WAL, transcripts and
journals. A synthetic 500-chunk replay reduced database growth from about
2 MiB to 96 KiB while adding 1.64 MiB of transcript files. Check total disk
usage over full retention windows before judging long-term growth.

## Alternatives and consequences

- PostgreSQL would support shared claims across hosts and concurrent writers.
  It adds a network dependency, service administration, migrations and recovery
  work. Local state is unavailable during a host outage. Use SQLite-aware
  backups for each database and test restoration of schedules, routing and
  usage. Reconcile pending deliveries before resuming work after a restore.
- Date partitions make whole-day expiry cheap. Tasks and retries cross midnight,
  so routing, deduplication and recovery would span files. Per-run files already
  allow independent expiry of the largest diagnostic payloads.
- A writer thread serializes only its own process. An IPC service or BBMB writer
  would need replies for claims, idempotent retries and recovery when the writer
  dies after committing. That adds another failure point to every claim.

## When to revisit

Investigate any lost or duplicate work immediately. Reopen the storage decision
if any of these conditions hold. These are review thresholds, not automatic
migration rules.

- SQLite exhausts the live write budget on two consecutive days, or a single
  maintenance transaction holds the writer for over one second on two runs.
- Staging to handler completion p95 exceeds five seconds for two consecutive
  hours and traces attribute the delay to SQLite.
- Combined storage keeps growing across two retention windows at comparable
  load, or projected free space falls below 30 days. Identify the growing
  files before considering partitions.
- Multiple hosts need to claim the same work, or tested backup and restore
  cannot meet the required recovery time or acceptable data loss.
