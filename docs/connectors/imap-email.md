# Connector: IMAP Email

Package: `go/handler/internal/connectors/imap`

Polls the bot mailbox over IMAP and turns each message into an email task.
Replies go out over SMTP.

## Config keys

- `imap_host`, `imap_port` (default `993`), `imap_username`
- `imap_use_ssl` (default `true`)
- `imap_password_env` (default `CHATTING_IMAP_PASSWORD`)
- `imap_mailbox` (default `INBOX`)
- `imap_search` (default `UNSEEN`)
- `imap_attachment_dir` (optional; defaults to the handler's temporary directory). Configure a directory shared with and readable by the worker when the processes use separate filesystems or private temporary directories.
- `smtp_host`, `smtp_port` (default `465`), `smtp_username`, `smtp_from`
- `smtp_use_ssl` (default `true`: implicit TLS)
- `smtp_starttls` (default `false`; `true` upgrades a plain connection, as on port 587, and defaults `smtp_use_ssl` to `false` when omitted)
- `smtp_password_env` (default `CHATTING_SMTP_PASSWORD`)
- `context_refs`

## Output mapping

- `source`: `email`
- `id` / `dedupe_key`: `email:<mailbox-hash>:<uidvalidity>:<uid>`.
  Fetching does not mark mail seen; the connector marks it seen after the task
  has been published and recorded, or when a previously published message is
  encountered again.
- `content`: `Subject: <subject>\n\n<body>`
- `actor`: the sender address, when it parses
- `reply_channel`: the sender address, otherwise `imap_username`, with
  `message_id`, `in_reply_to` and `references` in its metadata for threading

A missing or invalid `Date`
header falls back to the time the message was polled.

The worker-facing loopback server exposes `POST /api/imap/retrieve` with
`{"id":"email:<mailbox-hash>:<uidvalidity>:<uid>"}` to retrieve a known
ingress message, including attachments, without changing its read state or
re-enqueuing it. The mailbox hash and UID validity must match the current
mailbox. Use a shared `imap_attachment_dir` for worker access to attachments.
This endpoint has access to the configured mailbox and must remain restricted
to trusted local workers.

The UID-based identity replaces the old sequence-number identity. Deployments
using a search other than `UNSEEN` should review their search criterion before
upgrading: messages returned again under the new identity can be processed again.
