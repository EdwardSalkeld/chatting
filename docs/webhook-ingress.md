# Webhook transit probe

Resolved holds are recorded in the handler SQLite database in `github_webhook_hold_outcomes`. Each record includes the original delivery and hold reason, the final decision and reason, timestamps, and the staged notification ID when applicable. A notification ID means the notification was staged; consult the worker ledger for execution and replies. Unresolved events remain in `github_webhook_held`. The outcome record does not retain the payload.

Scheduled database maintenance expires unresolved holds after the configured diagnostic retention period (14 days by default), recording an `expired` outcome rather than claiming delivery. It also removes outcome records after the same period. Late registration can still use a separately recorded workflow observation. Maintenance must be enabled for this cleanup to run.

The handler starts an isolated IPv4 loopback listener on port `9468` by default.
Set `webhook_http_port` to `0` to disable it. The transit probe exposes
`POST /webhooks/test`, accepts any content type without credentials, and never
creates tasks. Keep the control, UI, and metrics listeners private.

When exposing webhooks, configure TLS termination and forward only the exact
`/webhooks/test` and `/webhooks/github` paths to this listener. Enforce request
size and rate limits at the public edge. The handler limits the test probe to
64 KiB and GitHub payloads to 25 MiB, and applies read/write/header timeouts.

A 200 JSON response contains `status: received` and a server-generated
`request_id`, also returned in `X-Request-ID`. Find the same ID in the handler's
`webhook_received` journal entry. Logs contain body size and at most the first
4096 bytes of body, JSON escaped, with a truncation flag. Headers and query
strings are omitted; the body is public, untrusted input and may contain personal
data. Normal journal retention applies. This is a receipt probe, not durable
delivery or a promise of processing. The test probe remains unauthenticated.

To verify the receiver locally:

```sh
curl --fail-with-body -i http://127.0.0.1:9468/webhooks/test \
  -H 'Content-Type: application/json' -d '{"probe":"transit"}'
```

Match the response request ID with the handler's `webhook_received` log.
For public ingress, also verify transit from outside the private network and
confirm unrelated app endpoints are inaccessible through the proxy.

## GitHub App receipt logging

`POST /webhooks/github` uses the same listener and bounded receipt logs, but
requires a valid `X-Hub-Signature-256` HMAC-SHA256 over the exact request body.
The key comes from the environment variable named by `github_webhook_secret_env`
(default `CHATTING_GITHUB_WEBHOOK_SECRET`). Supply that variable in the
handler process environment. Without it the endpoint returns 503, and the
handler refuses to start if delivery is enabled. Missing or
invalid signatures return 401 without logging the payload. Signed invalid JSON
returns 400. By default this endpoint only logs and records ownership; delivery
requires `github_webhook_delivery_enabled: true`. It makes no GitHub API calls.

Accepted requests log `github_webhook_received`, the server request ID, up to
4096 bytes of JSON-escaped body, and bounded GitHub event and delivery headers.
Those two routing headers are not authenticated by GitHub's body signature.
Signatures and other headers are not logged. All receipts, including drops and
retries, are logged with a `filter` decision (`keep`, `drop`, `needs_context`)
and a reason.

With delivery disabled, each accepted GitHub receipt includes `mode: log_only`; **only keeps** include a structured
`task_preview` using the existing `chatting.task.v1` BBMB ingress contract
(`TaskQueueMessage`, with a `TaskEnvelope`). This is a preview only: the public
receiver has no broker dependency. Keeps also include a compact
`notification_preview`. Previewing does not assign a work item. Live notifications
are assigned when they are published through the ingress loop; logging-only mode
does not create assignments, queue a task or launch a worker.

The adapter is event- and repository-independent, so additional subscriptions
and installations need no adapter changes. It records the event, action,
repository, sender, receipt time, and payload preview. The payload remains
limited to the first 4096 bytes with explicit size and truncation evidence;
extracted string fields and routing headers are limited to 256 bytes. Preview
content is untrusted external data. GitHub deliveries remain subject to the
25 MiB request limit; increasing App subscriptions does not raise it.

Envelope, task, trace and dedupe identities derive from `X-GitHub-Delivery`;
redeliveries retain those identities but are logged again without a second preview. If that header is
missing, identity falls back to a hash of event type and body. Header-derived
identities are correlation hints, not authenticated identities. Replies default
to the existing `log` channel rather than assuming an issue comment destination.
Live notifications use an event/body hash for task and envelope identity;
delivery headers remain correlation metadata. They contain only the event,
action, repository/subject and specific comment/review/thread/run/release IDs,
including GitHub's string `thread.node_id` as `review_thread_id` for review-thread events,
plus run attempt and commit when available. They do not include a payload body or
context bundle. The worker resumes its item session and fetches the details.

## Ownership and optional delivery

Ownership reuses #314's `work_item_artifacts` registry. A registered PR's events
return to its originating item. An unowned watched
issue/PR gets one dedicated item whose channel is that GitHub subject. Later
events reuse it, including after restart. Several related subjects can share an
item through explicit registration; conflicts are rejected, not reassigned.

Workspace ownership does not choose where the agent speaks. The handler preserves
the event's own channel and adds the item's originating conversation as context.
The agent receives `event_channel` and `associated_conversations`, and chooses
whether to comment on the issue/PR, reply inside a review thread, message the
associated Telegram conversation, use several destinations, or stay silent.
Every send explicitly selects its channel and target; no preferred reply address
replaces the event's origin. The legacy database column `preferred_reply_json`
is retained for compatibility, solely as origin context.

For GitHub sends, an issue/PR URL creates an ordinary comment. A PR review
comment URL ending in `#discussion_r<comment-id>` replies inside that thread.
Both use `app.main_reply` with channel `github`. Inline destinations must identify
a review **comment**, not the overall review ID.

The worker automatically registers PRs opened through `gh pr create`. Register
other related subjects against a task already owned by the desired item:

```sh
python3 -P -m app.main_work_items register-subject task:telegram:123 https://github.com/owner/repo/issues/45
python3 -P -m app.main_work_items register-pr task:telegram:123 https://github.com/owner/repo/pull/46
python3 -P -m app.main_work_items register-repository task:telegram:123 owner/repo
```

These call `/work-items/register-subject` (`task_id`, `subject_url`),
`/work-items/register-pr` (`task_id`, `pr_url`) and
`/work-items/register-repository` (`task_id`, `repository`) on the handler's
existing loopback API. Issues and PRs share GitHub's repository/number namespace.
The historical artifact kind `github_pr` stores either kind of numbered subject;
repository destinations use `github_repository`.

Releases require both the repository filter opt-in and a registered repository
destination. Missing destinations, event IDs or ambiguous workflow subjects are
`needs_context`, never General. Their full bounded event is retained in
`github_webhook_held` with a reason. There is no automatic enrichment or held-event
replay in this version: inspect the row, supply the missing registration/context
and redeliver the event through GitHub. A successful redelivery clears the held
record. Workflows linked to several PRs are held rather than guessing an owner,
unless that exact run has an explicit destination.

### Inspect events waiting for an owner or more context

`GET /github/webhooks/status` on the **loopback worker/egress API** (default
port 9467) reports the current held-event count, counts by reason, pending
notification count, registered workflow owners, and a page of held records:

```sh
curl --fail-with-body 'http://127.0.0.1:9467/github/webhooks/status?limit=50&offset=0'
```

Each record contains its event key, delivery id, reason, original receipt time,
body size, repository and available issue/PR/run URLs. Raw request bodies and
comment text are omitted. External metadata remains untrusted data. The page
is ordered by receipt time then event key; `limit` is 1–100 (default 50), and
`offset` is 0–1000000. Counts and the page share one database read transaction;
later pages can change if new events arrive or held records clear meanwhile.

This endpoint is not registered on public webhook ingress or the metrics
listener. It is GET-only, does not register an owner, retry a delivery or clear
a held record, and makes no GitHub API calls. Use it to distinguish logged hold
decisions from the actual current backlog. A registered workflow is listed with
its owning work item, so an audit can check whether unattended failures have
a destination rather than inferring one from a branch name.

### CI ownership without a PR link

When GitHub omits a PR-triggered run's `pull_requests`, match its repository and
`head_sha` against current watched PR heads. One match routes through that PR's
existing owner. Multiple matches stay held as `workflow_ambiguous_commit`;
unmatched failures remain held. This uses local watch state, including heads
recorded on suppressed own-PR events, and works for fork PRs without GitHub API
calls in the receiver. Old PR heads are not backfilled.

For runs with no matching PR or registered owner, complete successful results
are recorded for late run registration without holding the webhook.
Failures, incomplete results and ambiguous PR runs remain held.

For a run being awaited, explicitly register its owner before waiting:

```sh
python3 -P -m app.main_work_items register-run <task-id> https://github.com/owner/repo/actions/runs/123
```

That exact run takes precedence over PR matching. It reports every completed
outcome, including an initial success or cancellation; retries of the same
attempt are suppressed. Registrations persist for subsequent rerun attempts.
Registration is explicit; starting `gh run watch` does not register ownership.
The latest observed completion is saved even if its ordinary PR notification
was filtered. Registering after completion atomically queues that saved outcome
for the owner, without requiring redelivery. Re-registering or retrying does not
notify the same owner twice for an attempt. Only outcomes observed by this
receiver can be reconciled; registration does not fetch GitHub history.

For unattended runs without a watched PR, register a workflow destination using
its numeric workflow ID (the Actions run API's `workflow_id`):

```sh
python3 -P -m app.main_work_items register-workflow <task-id> https://github.com/owner/repo/actions/workflows/456
```

A workflow destination receives failures and the next successful run of that
workflow on the same branch, including when it installs a newer commit. That
event goes to the owning worker to interpret; the handler does not announce a
problem fixed. Routine successes remain filtered. PR check recovery stays
commit-specific.

Exact run ownership wins. For non-PR executions (pushes, manual deployments,
schedules), an explicitly registered workflow destination is used; an old PR
sharing the commit does not override it. PR-triggered runs use watched PR
ownership. Commit inference is restricted to PR-triggered runs; unregistered
non-PR runs without explicit PR links remain held. There is no implicit
repository-wide fallback or display-title/branch-name inference.

Both commands use the existing artifact registry and reject reassignment to
another item. The owning item's Telegram/GitHub conversation is supplied as
context; the agent chooses where to speak. An Actions page remains event context,
not an issue comment destination, and its transport channel falls back to logging.
Ordinary held events still require registration/context and redelivery. Explicit
run registration instead reconciles the saved completion. Receipt dedupe uses
the original event/body, while completion delivery uses a separate owner/run/
attempt identity. Workflow ordering advances for every valid observed completion
independently of destination and notification. An explicitly awaited older run
can complete without moving that shared ordering backward.

The worker API endpoints are `/work-items/register-run` (`task_id`, `run_url`)
and `/work-items/register-workflow` (`task_id`, `workflow_url`). Executor task
instructions include the run registration command; registration itself neither
starts a run nor enables delivery.
If delivery is paused, registration may stage a saved completion, but the queue
does not dispatch until delivery is enabled. Saved observations retain only the
latest attempt's compact notification per run, not full webhook payloads.

### Durable delivery

With `github_webhook_delivery_enabled: true`, filtering/watch/CI/dedupe state and
the compact pending notification commit in one SQLite transaction. A failure
rolls everything back so redelivery is safe. `github_webhook_pending` survives
restart; the ordinary ingress loop assigns the item, records the ledger and
publishes to `chatting.tasks.v2.<work_item_id>`, acknowledging the pending row after publication.
Broker retries retain task identity and worker inbox dedupe prevents a second
execution. Turning delivery off pauses pending notifications; it does not delete
them or replay events previously received in logging-only mode.

The worker uses the work-item ID as its conversation/session ID and workspace
key. See [session migration](conversation-executor.md). New dedicated GitHub
items, like all new handler-assigned work items, start on app-server; existing
items keep their chosen backend. Each item
queues events behind its active task. Webhook turns may complete silently when
the worker finds nothing to do. Semantic interpretation, review/comment grouping
and deciding whether to act belong to the worker. The handler does not infer
relationships from issue text or summarize reviews.

Delivery is configured separately by each deployment.

## Tag-to-watch filtering

`github_webhook_login` is the GitHub account the handler acts as. It has no
default; the deployment sets it, and the handler refuses to start with
`github_webhook_delivery_enabled: true` and no login. An external actor can start
watching an issue or PR by assigning it to that login (`assigned_to_us`), or by
directly `@mention`ing it in a new/edited issue or PR title/body, issue comment,
inline review comment, or review. Assignment matches the top-level `assignee`
changed by an `assigned` event, case-insensitively. Assignments to other users,
old assignee lists copied into parent objects, issue authorship and reviewer
status do not start a watch. Mentions match case-insensitively with boundaries,
so a longer login does not match; they use plain text matching, not a Markdown
parser. Own actions remain suppressed.

PRs authored by that login or a configured `github_webhook_self_logins` identity
are watched automatically, without a tag. The opening hook records the watch
even when it is a suppressed own action. Later PR/review hooks or ordinary PR
comments can also establish the watch when they include PR author metadata.
Other people's PRs still require an external tag. All of this applies only to
trusted senders (see below).

The handler stores watches in `github_webhook_watches` in its existing SQLite
DB, scoped by login, repository and issue/PR number. Watches survive restarts
and remain after close/merge, so reopen and late feedback are observed. There
is currently no unwatch command or expiry. Watches start from newly delivered
tagging or own-PR events; historical conversations are not fetched or backfilled.

Every subsequent related hook is inspected. Candidate task previews follow
these rules (an initial tag itself is always kept):

| Event | Keep on a watched subject |
| --- | --- |
| Issues | Open, reopen, close, assign/unassign; title/body edits that change more than whitespace |
| Issue comments | Created comments; body edits that change more than whitespace |
| Pull requests | Open/reopen/close, synchronize, ready/draft transitions, assignment/review request changes, meaningful title/body edits |
| PR reviews | Submitted, dismissed, meaningful body edits |
| PR review comments | Created, meaningful body edits |
| PR review threads | Resolved/unresolved |
| Releases | Published, non-draft, non-prerelease in explicitly opted-in repositories |
| Workflow runs | Completed failures/timeouts/action-required/startup failures for current watched PR commits; success clearing a recorded failure |

Other actions (including labels, milestones and comment deletion) are receipt
logs only. Synchronize events on an already watched draft update its tracked
head without starting an agent; other draft PR events carry `draft_tracking_only`.
An explicit initial tag still carries `tagged_in`. This is a preview filter, not permission to
execute work or post a reply.

Events whose sender is that login or an additional `github_webhook_self_logins`
identity (default: empty, which the deployment sets; for example a GitHub App's
`example-bot[bot]`) are dropped as `self_action`, while a
watch's PR head is still updated. Own mentions cannot subscribe unrelated
subjects; PR authorship can create a watch independently of the actor.

Issue, comment, pull request, review, review comment and review thread events
from any other sender must come from a login in
`github_webhook_trusted_senders` (default: empty; matched case-insensitively),
which the deployment sets. Anyone else, including bots, is dropped as
`untrusted_sender` before watch state is read or written, so outsiders cannot
start a watch, tag the login in, or add work to a watched subject such as
review comments on its own PRs. An empty list trusts nobody. The receipt log for
these drops records the sender with `body_omitted` and leaves out the payload.
Add a bot's login (for example `builder[bot]`) to the list to keep its comments
reaching the worker and notification triage.

Workflow runs are exempt: relevance comes from the watched PR and head SHA,
regardless of who triggered the run. Releases are also exempt, because each
repository is opted in explicitly and publishing a release needs write access.

`github_webhook_release_repositories` is an exact `owner/repo` list, empty by
default. Release opt-in is independent of personal watches. Workflow state in
`github_webhook_workflows` records outcomes per login/repository/workflow/commit;
older run numbers/attempts are ignored. Routine successes, cancellations and
progress hooks produce no previews. Missing PR links/head context or incomplete
edits produce `needs_context`, without GitHub API calls. Explicit branch/workflow
waits are not inferred; explicit run registrations deliver completed outcomes
including cancellations.

`github_webhook_unowned_failure_alert_chat_id` optionally names a Telegram chat
for unowned default-branch push workflow failures. Explicit run and workflow
owners take precedence. The handler routes failures and their subsequent
recoveries to that chat's work item; routine successes and cancellations stay
quiet. An empty value disables the fallback. Repository default-branch and run
identity fields must be present; ambiguous events continue to be held.

Delivery IDs and event/body hashes suppress repeated previews using the existing
SQLite idempotency table. Changing a delivery header does not defeat body-hash
deduplication. Missing-context events remain retryable. These records and watches
are committed atomically with pending notifications when delivery is enabled.
Logging-only previews still depend on journal delivery. State errors return
500 rather than acknowledging a decision. Signature verification precedes all
filter/state access. Payload previews still cap at 4096 bytes, but filtering reads
the entire accepted GitHub body up to the 25 MiB request limit.

## Optional automated notification triage

### Successful tracked-run collection

The native connector waits one minute from the first pending successful tracked
run before publishing it. Successful runs for the same work item, repository and
commit are delivered together, with every run's metadata in `completed_runs`.
The worker can check all outcomes and perform the follow-up once. A single run
is released after the same window. Failures, cancellations, comments and PR
events remain immediate; unrelated owners or commits are never combined.
Unregistered routine successes continue to be dropped by the existing filter.

The batch is frozen in SQLite before publication, including singleton releases.
Broker retries and handler restarts reuse its identity and contents. Later
completions form another collection window. Run-attempt delivery markers remain
intact, including late registration, so grouping cannot create a second delivery
of a member. This does not assert that every workflow for a commit has finished:
the list contains only the completions received during that window.

### Semantic comment triage

The worker can assess automated issue comments before admitting them to its
executor inbox, including comments that would otherwise become active-session
follow-ups. Chatting contains no notification author names or message parsers.
Owner policy lives at `notifications/rules.json` in a configured Git repository,
using the same schema and immutable-main-revision loader as personal inbox rules.
Repository, ref and path are not selected by incoming content.

The handler attaches signed comment body, author, ID and update time only when
GitHub identifies the author as a Bot and that author also sent the event.
Human comments, human edits of bot comments, initial watches, direct mentions of
the configured login, reviews and workflow completions bypass suppression.
The candidate metadata contains the complete accepted comment, not the truncated
journal preview. Oversized, incomplete or out-of-order candidates are forwarded.

Worker environment settings:

- `CHATTING_NOTIFICATION_RULES_REPO`: checkout with an `origin/main` containing
  `notifications/rules.json`; the loader fetches a private ref without changing
  the working tree.
- `TYPESAFE_API_KEY`: existing TypeSafe credential, never supplied to the executor.

The worker suppresses only a clear no (`noul <= 0.3`) to whether a notification adds information worth agent attention. Uncertainty, missing rules, failed fetches, malformed answers and provider errors forward. Missing credentials or rules repository also leave events on the normal forwarding path.
The TypeSafe request uses the existing bounded transport with an eight-second
request budget. Rules fetching also has bounded subprocess timeouts. The collector
durably stages candidate notifications before acknowledging them, and a separate
thread assesses them without blocking unrelated broker pickup. Later tasks for
the same work item wait for the earlier assessment.

Comparison context is scoped to subject and comment ID: current version,
previous observed version and last forwarded version. This does not compare
independent comments, fetch GitHub or infer relationships across work items.
“Forwarded” means admitted for execution, not a claim that the agent posted a reply.

`<worker-db-path>.notifications` stores decisions by task ID and the latest
comparison bodies per comment. A replay reuses the saved decision even if rules
changed. Decisions and comparison state commit together; forwarding or queuing
a suppressed completion then updates the worker inbox transactionally. Pending
assessments survive restart, and disabling optional triage forwards the backlog.
Missing/unavailable optional triage storage forwards events.
`notification_triage` journal records include rule revision, supplied IDs, model,
probability and compared event IDs, without message bodies or credentials.
An ingress `keep` receipt may therefore have a later worker triage decision that
suppresses executor work; audit both records rather than treating every absence
of an agent turn as a lost task.
The database contains comment bodies and follows the worker DB's local access
and backup policy; there is no automatic retention pruning in this version.

Before enforcing policy, replay labelled examples in a disposable database:

```sh
python -m app.worker.notification_replay --rules-repo /path/to/memory --input examples.jsonl
```

Each JSONL line has `task` (a normal task queue payload) and `expected_forward`
(boolean). Preserve event order and distinct task IDs; use genuine historical
versions where available. The command calls TypeSafe but never dispatches tasks,
changes live state or sends replies. Inspect false suppressions and observation
logs before enabling enforcement. Model classification tests use injected answers
and do not establish real-world accuracy. Deployment settings belong in Lab;
this change does not enable triage in an installation.

## GitHub App registration

Register an App with the subscriptions and repository permissions required
by the events you intend to receive. Set its webhook URL to the installation's
public `/webhooks/github` endpoint, and supply the same signing secret to the
App and handler. Keep installation identities, selected repositories and secret
storage in the deployment configuration.

An unsigned request should return 401 when the receiver is configured. Send a
signed ping and match its request ID in the handler logs, then use GitHub's App
delivery page to verify a real delivery receives HTTP 200. A synthetic ping
alone does not prove that an App is registered or installed.
