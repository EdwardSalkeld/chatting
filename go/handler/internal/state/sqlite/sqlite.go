package sqlite

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/EdwardSalkeld/chatting/go/handler/internal/contracts"
	"github.com/EdwardSalkeld/chatting/go/handler/internal/routing"
	_ "modernc.org/sqlite"
)

// ErrScheduleNotFound is returned when an operation targets a schedule that has no active version.
var ErrScheduleNotFound = errors.New("schedule not found")

// Reminder lifecycle errors are stable sentinels for API status mapping.
var (
	ErrReminderNotFound            = errors.New("reminder not found")
	ErrReminderIdempotencyConflict = errors.New("reminder idempotency key conflicts with a different request")
)

type Store struct {
	db          *sql.DB
	router      routing.Router
	resolveRuns RunResolver
}

// RunResolver returns the routing keys of the PRs a workflow run belongs to.
type RunResolver func(ctx context.Context, run routing.RunRef) ([]string, error)

// ResolveRunsWith lets CI notifications, which link only a workflow run, route
// to the work item that registered the run's PR.
func (store *Store) ResolveRunsWith(resolver RunResolver) {
	store.resolveRuns = resolver
}

type TaskLedgerRecord struct {
	TaskID      string
	EnvelopeID  string
	TraceID     string
	TaskMessage contracts.TaskQueueMessage
	CreatedAt   time.Time
}

type CompletedTaskRecord struct {
	TaskID      string
	EnvelopeID  string
	TraceID     string
	CompletedAt time.Time
}

type StagedEgressRecord struct {
	TaskID        string
	EventID       string
	Sequence      int
	EgressMessage contracts.EgressQueueMessage
	CreatedAt     time.Time
}

type TelegramChatObservation struct {
	ChatID      string
	ChatType    *string
	Title       *string
	Username    *string
	UpdateID    int64
	UpdateKind  string
	MessageDate *time.Time
	RetrievedAt time.Time
}

type TelegramAttachmentRecord struct {
	AttachmentPath   string
	AttachmentURI    string
	TaskID           string
	EnvelopeID       string
	CreatedAt        time.Time
	EligibleAfter    *time.Time
	DeletedAt        *time.Time
	CleanupAttempts  int
	LastCleanupError *string
}

type TelegramAttachmentCleanupResult struct {
	DeletedCount   int
	MissingCount   int
	FailedCount    int
	ReclaimedBytes int64
}

type ScheduleRecord struct {
	ScheduleID         string
	Version            int
	Status             string
	JobName            string
	Content            string
	Cron               string
	Timezone           string
	ContextRefs        []string
	PromptContext      []string
	ReplyChannelType   string
	ReplyChannelTarget string
	CreatedAt          time.Time
	CreatedBy          string
	SupersededAt       *time.Time
}

type ScheduleInput struct {
	JobName            string
	Content            string
	Cron               string
	Timezone           string
	ContextRefs        []string
	PromptContext      []string
	ReplyChannelType   string
	ReplyChannelTarget string
	CreatedBy          string
}

func Open(ctx context.Context, dbPath string) (*Store, error) {
	if strings.TrimSpace(dbPath) == "" {
		return nil, errors.New("db_path is required")
	}
	dir := filepath.Dir(dbPath)
	if dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, err
		}
	}
	// The handler writes to this DB from two places concurrently now: the
	// ingress Run loop and the synchronous egress HTTP endpoint. Without a busy
	// timeout the second writer fails immediately with SQLITE_BUSY ("database is
	// locked"); busy_timeout makes it wait for the lock instead, and WAL lets
	// reads proceed alongside a writer. Applied per-connection via the modernc
	// DSN so every pooled connection gets them.
	separator := "?"
	if strings.Contains(dbPath, "?") {
		separator = "&"
	}
	dsn := dbPath + separator + "_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	// SQLite has one writer. Keep handler ingress and synchronous egress on one
	// connection so a read-then-write transaction cannot race another pooled
	// connection and fail while upgrading its snapshot to a write lock.
	db.SetMaxOpenConns(1)
	store := &Store{db: db, router: routing.PersistentLaneRouter{}}
	if err := store.initialize(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	return store, nil
}

func (store *Store) Close() error {
	return store.db.Close()
}

func (store *Store) initialize(ctx context.Context) error {
	statements := []string{
		`CREATE TABLE IF NOT EXISTS instructions_updates (id INTEGER PRIMARY KEY CHECK (id = 1), generation INTEGER NOT NULL)`,
		`CREATE TABLE IF NOT EXISTS secret_requests (
			id TEXT PRIMARY KEY, token_hash TEXT NOT NULL UNIQUE, work_item_id TEXT NOT NULL,
			label TEXT NOT NULL, expires_at TEXT NOT NULL, status TEXT NOT NULL,
			reply_json TEXT NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS github_webhook_held (
			event_key TEXT PRIMARY KEY, event TEXT NOT NULL, delivery TEXT NOT NULL,
			body BLOB NOT NULL, reason TEXT NOT NULL, received_at TEXT NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS github_webhook_hold_outcomes (
            event_key TEXT NOT NULL, event TEXT NOT NULL, delivery TEXT NOT NULL,
            hold_reason TEXT NOT NULL, held_at TEXT NOT NULL, outcome TEXT NOT NULL,
            outcome_reason TEXT NOT NULL, notification_id TEXT NOT NULL, resolved_at TEXT NOT NULL
        )`,
		`CREATE INDEX IF NOT EXISTS github_webhook_held_received_at ON github_webhook_held(received_at)`,
		`CREATE INDEX IF NOT EXISTS github_webhook_hold_outcomes_resolved_at ON github_webhook_hold_outcomes(resolved_at)`,
		`CREATE TABLE IF NOT EXISTS github_webhook_observed_runs (
			run_url TEXT PRIMARY KEY, attempt INTEGER NOT NULL, envelope_json TEXT NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS github_webhook_pending (
			envelope_id TEXT PRIMARY KEY, envelope_json TEXT NOT NULL,
			created_at TEXT NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS github_webhook_watches (
			watch_key TEXT PRIMARY KEY, state TEXT NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS github_webhook_workflows (
			workflow_key TEXT PRIMARY KEY, state TEXT NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS idempotency_keys (
			source TEXT NOT NULL,
			dedupe_key TEXT NOT NULL,
			seen_at TEXT NOT NULL,
			PRIMARY KEY (source, dedupe_key)
		)`,
		`CREATE TABLE IF NOT EXISTS task_ledger (
			task_id TEXT PRIMARY KEY,
			envelope_id TEXT NOT NULL,
			trace_id TEXT NOT NULL,
			task_payload_json TEXT NOT NULL,
			created_at TEXT NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS work_items (
			work_item_id TEXT PRIMARY KEY,
			preferred_reply_json TEXT NOT NULL,
			created_at TEXT NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS work_item_routes (
			route_kind TEXT NOT NULL,
			route_key TEXT NOT NULL,
			work_item_id TEXT NOT NULL,
			PRIMARY KEY (route_kind, route_key)
		)`,
		`CREATE TABLE IF NOT EXISTS work_item_telegram_topics (
			work_item_id TEXT PRIMARY KEY,
			chat_id TEXT NOT NULL,
			name TEXT NOT NULL,
			topic_id INTEGER,
			UNIQUE(chat_id,topic_id)
		)`,
		`CREATE TABLE IF NOT EXISTS work_item_artifacts (
			kind TEXT NOT NULL,
			artifact_key TEXT NOT NULL,
			work_item_id TEXT NOT NULL,
			PRIMARY KEY (kind, artifact_key)
		)`,
		`CREATE TABLE IF NOT EXISTS task_assignments (
			task_id TEXT PRIMARY KEY,
			work_item_id TEXT NOT NULL,
			route_reason TEXT NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS completed_task_ledger (
			task_id TEXT PRIMARY KEY,
			envelope_id TEXT NOT NULL,
			trace_id TEXT NOT NULL,
			completed_at TEXT NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS dispatched_event_ids (
			task_id TEXT NOT NULL,
			event_id TEXT NOT NULL,
			dispatched_at TEXT NOT NULL,
			PRIMARY KEY (task_id, event_id)
		)`,
		`CREATE TABLE IF NOT EXISTS egress_sequence_state (
			task_id TEXT PRIMARY KEY,
			next_sequence INTEGER NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS staged_egress_events (
			task_id TEXT NOT NULL,
			event_id TEXT NOT NULL,
			sequence INTEGER NOT NULL,
			payload_json TEXT NOT NULL,
			created_at TEXT NOT NULL,
			PRIMARY KEY (task_id, event_id)
		)`,
		`CREATE TABLE IF NOT EXISTS telegram_chat_registry (
			chat_id TEXT PRIMARY KEY,
			chat_type TEXT,
			title TEXT,
			username TEXT,
			first_seen_at TEXT NOT NULL,
			last_retrieved_at TEXT NOT NULL,
			last_message_at TEXT,
			last_update_id INTEGER NOT NULL,
			last_update_kind TEXT NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS telegram_attachment_ledger (
			attachment_path TEXT PRIMARY KEY,
			attachment_uri TEXT NOT NULL,
			task_id TEXT NOT NULL,
			envelope_id TEXT NOT NULL,
			created_at TEXT NOT NULL,
			eligible_after TEXT,
			deleted_at TEXT,
			cleanup_attempts INTEGER NOT NULL,
			last_cleanup_error TEXT
		)`,
		`CREATE INDEX IF NOT EXISTS idx_telegram_attachments_pending_eligible
			ON telegram_attachment_ledger (eligible_after)
			WHERE deleted_at IS NULL AND eligible_after IS NOT NULL`,
		`CREATE INDEX IF NOT EXISTS idx_telegram_attachments_pending_created
			ON telegram_attachment_ledger (created_at)
			WHERE deleted_at IS NULL`,
		// Poll cursors for the removed GitHub polling connector.
		`DROP TABLE IF EXISTS github_assignment_checkpoints`,
		`CREATE TABLE IF NOT EXISTS schedules (
			row_id INTEGER PRIMARY KEY AUTOINCREMENT,
			schedule_id TEXT NOT NULL,
			version INTEGER NOT NULL,
			status TEXT NOT NULL,
			job_name TEXT NOT NULL,
			content TEXT NOT NULL,
			cron TEXT NOT NULL,
			timezone TEXT NOT NULL,
			context_refs TEXT NOT NULL,
			prompt_context TEXT NOT NULL,
			reply_channel_type TEXT NOT NULL,
			reply_channel_target TEXT NOT NULL,
			created_at TEXT NOT NULL,
			created_by TEXT NOT NULL,
			superseded_at TEXT
		)`,
		`CREATE INDEX IF NOT EXISTS idx_schedules_schedule_id_status ON schedules (schedule_id, status)`,
		`CREATE TABLE IF NOT EXISTS reminders (
			row_id INTEGER PRIMARY KEY AUTOINCREMENT,
			reminder_id TEXT NOT NULL,
			revision INTEGER NOT NULL,
			status TEXT NOT NULL,
			run_at TEXT NOT NULL,
			prompt TEXT NOT NULL,
			context_refs TEXT NOT NULL,
			prompt_context TEXT NOT NULL,
			reply_channel_type TEXT NOT NULL,
			reply_channel_target TEXT NOT NULL,
			reply_channel_metadata TEXT NOT NULL,
			created_from_task_id TEXT NOT NULL,
			created_by TEXT NOT NULL,
			idempotency_key TEXT NOT NULL UNIQUE,
			request_fingerprint TEXT NOT NULL,
			created_at TEXT NOT NULL,
			updated_at TEXT NOT NULL,
			fired_at TEXT,
			cancelled_at TEXT,
			UNIQUE (reminder_id, revision)
		)`,
		`CREATE INDEX IF NOT EXISTS idx_reminders_status_run_at ON reminders (status, run_at)`,
		`CREATE INDEX IF NOT EXISTS idx_reminders_reminder_id_revision ON reminders (reminder_id, revision DESC)`,
	}
	for _, statement := range statements {
		if _, err := store.db.ExecContext(ctx, statement); err != nil {
			return err
		}
	}
	for _, table := range []string{"task_ledger", "completed_task_ledger", "dispatched_event_ids", "staged_egress_events", "telegram_attachment_ledger"} {
		if err := store.ensureColumn(ctx, table, "work_item_id", "TEXT"); err != nil {
			return err
		}
	}
	return nil
}

func (store *Store) ensureColumn(ctx context.Context, table string, column string, columnType string) error {
	present, err := exists(store.db.QueryRowContext(ctx, `SELECT 1 FROM pragma_table_info(?) WHERE name = ?`, table, column))
	if err != nil || present {
		return err
	}
	_, err = store.db.ExecContext(ctx, "ALTER TABLE "+table+" ADD COLUMN "+column+" "+columnType)
	return err
}

const scheduleSelectColumns = `SELECT
	schedule_id,
	version,
	status,
	job_name,
	content,
	cron,
	timezone,
	context_refs,
	prompt_context,
	reply_channel_type,
	reply_channel_target,
	created_at,
	created_by,
	superseded_at`

func (store *Store) ListActiveSchedules(ctx context.Context) ([]ScheduleRecord, error) {
	rows, err := store.db.QueryContext(
		ctx,
		scheduleSelectColumns+`
		FROM schedules
		WHERE status = 'active'
		ORDER BY job_name ASC`,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanAll(rows, scanScheduleRecord)
}

func (store *Store) GetActiveSchedule(ctx context.Context, scheduleID string) (*ScheduleRecord, error) {
	if strings.TrimSpace(scheduleID) == "" {
		return nil, errors.New("schedule_id is required")
	}
	return optional(scanScheduleRecord(store.db.QueryRowContext(
		ctx,
		scheduleSelectColumns+`
		FROM schedules
		WHERE schedule_id = ? AND status = 'active'`,
		scheduleID,
	)))
}

func (store *Store) GetScheduleHistory(ctx context.Context, scheduleID string) ([]ScheduleRecord, error) {
	if strings.TrimSpace(scheduleID) == "" {
		return nil, errors.New("schedule_id is required")
	}
	rows, err := store.db.QueryContext(
		ctx,
		scheduleSelectColumns+`
		FROM schedules
		WHERE schedule_id = ?
		ORDER BY version DESC`,
		scheduleID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanAll(rows, scanScheduleRecord)
}

func (store *Store) CreateSchedule(ctx context.Context, input ScheduleInput) (ScheduleRecord, error) {
	record := scheduleRecordFromInput(randomID("sched_", 8), 1, input, time.Now())
	if err := store.insertScheduleRow(ctx, store.db, record); err != nil {
		return ScheduleRecord{}, err
	}
	return record, nil
}

func (store *Store) ReplaceSchedule(ctx context.Context, scheduleID string, input ScheduleInput) (ScheduleRecord, error) {
	if strings.TrimSpace(scheduleID) == "" {
		return ScheduleRecord{}, errors.New("schedule_id is required")
	}
	tx, err := store.db.BeginTx(ctx, nil)
	if err != nil {
		return ScheduleRecord{}, err
	}
	defer rollbackUnlessCommitted(tx)

	current, err := scanScheduleRecord(tx.QueryRowContext(
		ctx,
		scheduleSelectColumns+`
		FROM schedules
		WHERE schedule_id = ? AND status = 'active'`,
		scheduleID,
	))
	if errors.Is(err, sql.ErrNoRows) {
		return ScheduleRecord{}, ErrScheduleNotFound
	}
	if err != nil {
		return ScheduleRecord{}, err
	}
	now := time.Now().UTC()
	if _, err := tx.ExecContext(
		ctx,
		`UPDATE schedules
		SET status = 'dead', superseded_at = ?
		WHERE schedule_id = ? AND status = 'active'`,
		formatTimestamp(now),
		scheduleID,
	); err != nil {
		return ScheduleRecord{}, err
	}
	record := scheduleRecordFromInput(scheduleID, current.Version+1, input, now)
	if err := store.insertScheduleRow(ctx, tx, record); err != nil {
		return ScheduleRecord{}, err
	}
	if err := tx.Commit(); err != nil {
		return ScheduleRecord{}, err
	}
	return record, nil
}

func (store *Store) MarkScheduleDead(ctx context.Context, scheduleID string) (bool, error) {
	if strings.TrimSpace(scheduleID) == "" {
		return false, errors.New("schedule_id is required")
	}
	tx, err := store.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer rollbackUnlessCommitted(tx)

	result, err := tx.ExecContext(
		ctx,
		`UPDATE schedules
		SET status = 'dead', superseded_at = ?
		WHERE schedule_id = ? AND status = 'active'`,
		formatTimestamp(time.Now()),
		scheduleID,
	)
	if err != nil {
		return false, err
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return affected > 0, nil
}

func (store *Store) insertScheduleRow(ctx context.Context, exec scheduleExecer, record ScheduleRecord) error {
	contextRefs, err := encodeStringList(record.ContextRefs)
	if err != nil {
		return err
	}
	promptContext, err := encodeStringList(record.PromptContext)
	if err != nil {
		return err
	}
	var supersededAt any
	if record.SupersededAt != nil {
		supersededAt = formatTimestamp(*record.SupersededAt)
	}
	_, err = exec.ExecContext(
		ctx,
		`INSERT INTO schedules (
			schedule_id,
			version,
			status,
			job_name,
			content,
			cron,
			timezone,
			context_refs,
			prompt_context,
			reply_channel_type,
			reply_channel_target,
			created_at,
			created_by,
			superseded_at
		)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		record.ScheduleID,
		record.Version,
		record.Status,
		record.JobName,
		record.Content,
		record.Cron,
		record.Timezone,
		contextRefs,
		promptContext,
		record.ReplyChannelType,
		record.ReplyChannelTarget,
		formatTimestamp(record.CreatedAt),
		record.CreatedBy,
		supersededAt,
	)
	return err
}

type scheduleExecer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scheduleRecordFromInput(scheduleID string, version int, input ScheduleInput, now time.Time) ScheduleRecord {
	timezone := strings.TrimSpace(input.Timezone)
	if timezone == "" {
		timezone = "UTC"
	}
	createdBy := strings.TrimSpace(input.CreatedBy)
	if createdBy == "" {
		createdBy = "api"
	}
	contextRefs := input.ContextRefs
	if contextRefs == nil {
		contextRefs = []string{}
	}
	promptContext := input.PromptContext
	if promptContext == nil {
		promptContext = []string{}
	}
	return ScheduleRecord{
		ScheduleID:         scheduleID,
		Version:            version,
		Status:             "active",
		JobName:            input.JobName,
		Content:            input.Content,
		Cron:               input.Cron,
		Timezone:           timezone,
		ContextRefs:        contextRefs,
		PromptContext:      promptContext,
		ReplyChannelType:   input.ReplyChannelType,
		ReplyChannelTarget: input.ReplyChannelTarget,
		CreatedAt:          now.UTC(),
		CreatedBy:          createdBy,
	}
}

func scanScheduleRecord(scanner rowScanner) (ScheduleRecord, error) {
	record := ScheduleRecord{}
	var contextRefs, promptContext, createdAt string
	var supersededAt sql.NullString
	if err := scanner.Scan(
		&record.ScheduleID,
		&record.Version,
		&record.Status,
		&record.JobName,
		&record.Content,
		&record.Cron,
		&record.Timezone,
		&contextRefs,
		&promptContext,
		&record.ReplyChannelType,
		&record.ReplyChannelTarget,
		&createdAt,
		&record.CreatedBy,
		&supersededAt,
	); err != nil {
		return ScheduleRecord{}, err
	}
	decodedContextRefs, err := decodeStringList(contextRefs)
	if err != nil {
		return ScheduleRecord{}, err
	}
	record.ContextRefs = decodedContextRefs
	decodedPromptContext, err := decodeStringList(promptContext)
	if err != nil {
		return ScheduleRecord{}, err
	}
	record.PromptContext = decodedPromptContext
	parsedCreatedAt, err := parseTimestamp(createdAt)
	if err != nil {
		return ScheduleRecord{}, err
	}
	record.CreatedAt = parsedCreatedAt
	if supersededAt.Valid {
		parsed, err := parseTimestamp(supersededAt.String)
		if err != nil {
			return ScheduleRecord{}, err
		}
		record.SupersededAt = &parsed
	}
	return record, nil
}

func encodeStringList(values []string) (string, error) {
	if values == nil {
		values = []string{}
	}
	encoded, err := json.Marshal(values)
	if err != nil {
		return "", err
	}
	return string(encoded), nil
}

func decodeStringList(raw string) ([]string, error) {
	values := []string{}
	if strings.TrimSpace(raw) == "" {
		return values, nil
	}
	if err := json.Unmarshal([]byte(raw), &values); err != nil {
		return nil, err
	}
	if values == nil {
		values = []string{}
	}
	return values, nil
}

func (store *Store) RecordTelegramTaskAttachments(ctx context.Context, taskMessage contracts.TaskQueueMessage, attachmentRootDir string) (int, error) {
	if taskMessage.Envelope.Source != "im" || taskMessage.Envelope.ReplyChannel.Type != "telegram" {
		return 0, nil
	}
	rootDir, err := filepath.Abs(defaultTelegramAttachmentRoot(attachmentRootDir))
	if err != nil {
		return 0, err
	}
	type trackedAttachment struct {
		path string
		uri  string
	}
	tracked := []trackedAttachment{}
	for _, attachment := range taskMessage.Envelope.Attachments {
		path, ok := trackedTelegramAttachmentPath(attachment.URI, rootDir)
		if ok {
			tracked = append(tracked, trackedAttachment{path: path, uri: attachment.URI})
		}
	}
	if len(tracked) == 0 {
		return 0, nil
	}
	createdAt := formatTimestamp(time.Now())
	tx, err := store.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer rollbackUnlessCommitted(tx)
	inserted := 0
	for _, attachment := range tracked {
		result, err := tx.ExecContext(
			ctx,
			`INSERT OR IGNORE INTO telegram_attachment_ledger (
				attachment_path,
				attachment_uri,
				task_id,
				envelope_id,
				created_at,
				eligible_after,
				deleted_at,
				cleanup_attempts,
				last_cleanup_error,
				work_item_id
			)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			attachment.path,
			attachment.uri,
			taskMessage.TaskID,
			taskMessage.Envelope.ID,
			createdAt,
			nil,
			nil,
			0,
			nil,
			taskMessage.WorkItemID,
		)
		if err != nil {
			return 0, err
		}
		rows, err := result.RowsAffected()
		if err != nil {
			return 0, err
		}
		inserted += int(rows)
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return inserted, nil
}

func (store *Store) MarkTelegramTaskAttachmentsEligible(ctx context.Context, taskID string, eligibleAfter time.Time) (int, error) {
	if strings.TrimSpace(taskID) == "" {
		return 0, errors.New("task_id is required")
	}
	result, err := store.db.ExecContext(
		ctx,
		`UPDATE telegram_attachment_ledger
		SET eligible_after = ?, last_cleanup_error = NULL
		WHERE task_id = ? AND deleted_at IS NULL`,
		formatTimestamp(eligibleAfter),
		taskID,
	)
	if err != nil {
		return 0, err
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return 0, err
	}
	return int(rows), nil
}

func (store *Store) CleanupTelegramAttachments(ctx context.Context, attachmentRootDir string, notAfter time.Time, maxAgeCutoff time.Time) (TelegramAttachmentCleanupResult, error) {
	rootDir, err := filepath.Abs(defaultTelegramAttachmentRoot(attachmentRootDir))
	if err != nil {
		return TelegramAttachmentCleanupResult{}, err
	}
	// Match each OR branch to its partial index so SQLite can use two range
	// searches and return an attachment that qualifies both ways only once.
	rows, err := store.db.QueryContext(
		ctx,
		telegramAttachmentSelectColumns+`
		FROM telegram_attachment_ledger
		WHERE (deleted_at IS NULL AND eligible_after IS NOT NULL AND eligible_after <= ?)
		   OR (deleted_at IS NULL AND created_at <= ? AND NOT EXISTS (
			SELECT 1 FROM task_ledger WHERE task_ledger.task_id = telegram_attachment_ledger.task_id
		   ))
		ORDER BY created_at ASC`,
		formatTimestamp(notAfter),
		formatTimestamp(maxAgeCutoff),
	)
	if err != nil {
		return TelegramAttachmentCleanupResult{}, err
	}
	candidates, err := scanAll(rows, scanTelegramAttachmentRecord)
	if closeErr := rows.Close(); closeErr != nil && err == nil {
		err = closeErr
	}
	if err != nil {
		return TelegramAttachmentCleanupResult{}, err
	}
	result := TelegramAttachmentCleanupResult{}
	for _, candidate := range candidates {
		if !pathWithinRoot(candidate.AttachmentPath, rootDir) {
			if markErr := store.markTelegramAttachmentCleanupFailed(ctx, candidate.AttachmentPath, "attachment_path_outside_root"); markErr != nil {
				return result, markErr
			}
			result.FailedCount++
			continue
		}
		info, statErr := os.Stat(candidate.AttachmentPath)
		if errors.Is(statErr, os.ErrNotExist) {
			if err := store.markTelegramAttachmentDeleted(ctx, candidate.AttachmentPath); err != nil {
				return result, err
			}
			result.MissingCount++
			continue
		}
		if statErr != nil {
			if markErr := store.markTelegramAttachmentCleanupFailed(ctx, candidate.AttachmentPath, statErr.Error()); markErr != nil {
				return result, markErr
			}
			result.FailedCount++
			continue
		}
		reclaimedBytes := int64(0)
		if info.Mode().IsRegular() {
			reclaimedBytes = info.Size()
		}
		if err := os.Remove(candidate.AttachmentPath); err != nil {
			if markErr := store.markTelegramAttachmentCleanupFailed(ctx, candidate.AttachmentPath, err.Error()); markErr != nil {
				return result, markErr
			}
			result.FailedCount++
			continue
		}
		if err := store.markTelegramAttachmentDeleted(ctx, candidate.AttachmentPath); err != nil {
			return result, err
		}
		result.DeletedCount++
		result.ReclaimedBytes += reclaimedBytes
	}
	return result, nil
}

func (store *Store) CleanupTelegramAttachmentsForRuntime(ctx context.Context, attachmentRootDir string, notAfter time.Time, maxAgeCutoff time.Time) error {
	_, err := store.CleanupTelegramAttachments(ctx, attachmentRootDir, notAfter, maxAgeCutoff)
	return err
}

func (store *Store) RecordTelegramChat(ctx context.Context, observation TelegramChatObservation) error {
	if strings.TrimSpace(observation.ChatID) == "" {
		return errors.New("chat_id is required")
	}
	if strings.TrimSpace(observation.UpdateKind) == "" {
		return errors.New("update_kind is required")
	}
	retrievedAt := observation.RetrievedAt
	if retrievedAt.IsZero() {
		retrievedAt = time.Now().UTC()
	}
	var messageDate any
	if observation.MessageDate != nil {
		messageDate = formatTimestamp(*observation.MessageDate)
	}
	_, err := store.db.ExecContext(
		ctx,
		`INSERT INTO telegram_chat_registry (
			chat_id,
			chat_type,
			title,
			username,
			first_seen_at,
			last_retrieved_at,
			last_message_at,
			last_update_id,
			last_update_kind
		)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(chat_id) DO UPDATE SET
			chat_type = COALESCE(excluded.chat_type, telegram_chat_registry.chat_type),
			title = COALESCE(excluded.title, telegram_chat_registry.title),
			username = COALESCE(excluded.username, telegram_chat_registry.username),
			last_retrieved_at = excluded.last_retrieved_at,
			last_message_at = COALESCE(excluded.last_message_at, telegram_chat_registry.last_message_at),
			last_update_id = excluded.last_update_id,
			last_update_kind = excluded.last_update_kind`,
		observation.ChatID,
		nullableString(observation.ChatType),
		nullableString(observation.Title),
		nullableString(observation.Username),
		formatTimestamp(retrievedAt),
		formatTimestamp(retrievedAt),
		messageDate,
		observation.UpdateID,
		observation.UpdateKind,
	)
	return err
}

func (store *Store) Seen(ctx context.Context, source string, dedupeKey string) (bool, error) {
	if strings.TrimSpace(source) == "" {
		return false, errors.New("source is required")
	}
	if strings.TrimSpace(dedupeKey) == "" {
		return false, errors.New("dedupe_key is required")
	}
	return exists(store.db.QueryRowContext(
		ctx,
		`SELECT 1 FROM idempotency_keys WHERE source = ? AND dedupe_key = ?`,
		source,
		dedupeKey,
	))
}

func (store *Store) MarkSeen(ctx context.Context, source string, dedupeKey string) error {
	if strings.TrimSpace(source) == "" {
		return errors.New("source is required")
	}
	if strings.TrimSpace(dedupeKey) == "" {
		return errors.New("dedupe_key is required")
	}
	_, err := store.db.ExecContext(
		ctx,
		`INSERT OR IGNORE INTO idempotency_keys (source, dedupe_key, seen_at)
		VALUES (?, ?, ?)`,
		source,
		dedupeKey,
		formatTimestamp(time.Now()),
	)
	return err
}

// OldestOpenTaskAge includes work waiting in BBMB, running and awaiting completion.
func (store *Store) OldestOpenTaskAge(ctx context.Context) (float64, error) {
	var age float64
	err := store.db.QueryRowContext(ctx, `SELECT max(0,coalesce((julianday('now')-julianday(min(created_at)))*86400,0)) FROM task_ledger`).Scan(&age)
	return age, err
}

func (store *Store) RecordTask(ctx context.Context, taskMessage contracts.TaskQueueMessage) error {
	if err := taskMessage.Validate(); err != nil {
		return err
	}
	payload, err := json.Marshal(taskMessage)
	if err != nil {
		return err
	}
	// Publication can succeed even if its reply is lost. A replay must
	// neither reopen completed work nor reset the age of an outstanding task.
	_, err = store.db.ExecContext(ctx, `INSERT OR IGNORE INTO task_ledger
        (task_id,envelope_id,trace_id,task_payload_json,created_at,work_item_id)
        SELECT ?,?,?,?,?,? WHERE NOT EXISTS (SELECT 1 FROM completed_task_ledger WHERE task_id=?)`,
		taskMessage.TaskID, taskMessage.Envelope.ID, taskMessage.TraceID, string(payload),
		formatTimestamp(time.Now()), taskMessage.WorkItemID, taskMessage.TaskID)
	return err
}

func (store *Store) GetTask(ctx context.Context, taskID string) (*TaskLedgerRecord, error) {
	if strings.TrimSpace(taskID) == "" {
		return nil, errors.New("task_id is required")
	}
	var payload string
	var createdAt string
	record := TaskLedgerRecord{}
	err := store.db.QueryRowContext(
		ctx,
		`SELECT task_id, envelope_id, trace_id, task_payload_json, created_at
		FROM task_ledger
		WHERE task_id = ?`,
		taskID,
	).Scan(&record.TaskID, &record.EnvelopeID, &record.TraceID, &payload, &createdAt)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	taskMessage, err := contracts.DecodeTaskQueueMessage([]byte(payload))
	if err != nil {
		return nil, err
	}
	parsedCreatedAt, err := parseTimestamp(createdAt)
	if err != nil {
		return nil, fmt.Errorf("parse task_ledger.created_at: %w", err)
	}
	record.TaskMessage = taskMessage
	record.CreatedAt = parsedCreatedAt
	return &record, nil
}

func (store *Store) MarkTaskCompleted(ctx context.Context, taskID string, envelopeID string, traceID string) error {
	return store.completeTask(ctx, taskID, envelopeID, traceID, "")
}

// CompleteStagedEvent persists the completion event ID and completes its task
// in the same transaction as removal of staged events and sequence state.
func (store *Store) CompleteStagedEvent(ctx context.Context, taskID, envelopeID, traceID, eventID string) error {
	if strings.TrimSpace(eventID) == "" {
		return errors.New("event_id is required")
	}
	return store.completeTask(ctx, taskID, envelopeID, traceID, eventID)
}

func (store *Store) completeTask(ctx context.Context, taskID string, envelopeID string, traceID string, eventID string) error {
	if strings.TrimSpace(taskID) == "" {
		return errors.New("task_id is required")
	}
	if strings.TrimSpace(envelopeID) == "" {
		return errors.New("envelope_id is required")
	}
	if strings.TrimSpace(traceID) == "" {
		return errors.New("trace_id is required")
	}
	tx, err := store.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer rollbackUnlessCommitted(tx)
	if eventID != "" {
		if _, err := tx.ExecContext(ctx,
			`INSERT OR IGNORE INTO dispatched_event_ids (task_id, event_id, dispatched_at, work_item_id)
			VALUES (?, ?, ?, (SELECT work_item_id FROM task_assignments WHERE task_id = ?))`,
			taskID, eventID, formatTimestamp(time.Now()), taskID); err != nil {
			return err
		}
	}

	if _, err := tx.ExecContext(
		ctx,
		`INSERT OR REPLACE INTO completed_task_ledger (
			task_id,
			envelope_id,
			trace_id,
			completed_at,
			work_item_id
		)
		VALUES (?, ?, ?, ?, (SELECT work_item_id FROM task_assignments WHERE task_id = ?))`,
		taskID,
		envelopeID,
		traceID,
		formatTimestamp(time.Now()),
		taskID,
	); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM task_ledger WHERE task_id = ?`, taskID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM egress_sequence_state WHERE task_id = ?`, taskID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM staged_egress_events WHERE task_id = ?`, taskID); err != nil {
		return err
	}
	return tx.Commit()
}

func (store *Store) GetCompletedTask(ctx context.Context, taskID string) (*CompletedTaskRecord, error) {
	if strings.TrimSpace(taskID) == "" {
		return nil, errors.New("task_id is required")
	}
	record := CompletedTaskRecord{}
	var completedAt string
	err := store.db.QueryRowContext(
		ctx,
		`SELECT task_id, envelope_id, trace_id, completed_at
		FROM completed_task_ledger
		WHERE task_id = ?`,
		taskID,
	).Scan(&record.TaskID, &record.EnvelopeID, &record.TraceID, &completedAt)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	parsedCompletedAt, err := parseTimestamp(completedAt)
	if err != nil {
		return nil, fmt.Errorf("parse completed_task_ledger.completed_at: %w", err)
	}
	record.CompletedAt = parsedCompletedAt
	return &record, nil
}

func (store *Store) IsTaskCompleted(ctx context.Context, taskID string, envelopeID string) (bool, error) {
	record, err := store.GetCompletedTask(ctx, taskID)
	if err != nil || record == nil {
		return false, err
	}
	return record.EnvelopeID == envelopeID, nil
}

func (store *Store) MarkDispatchedEventID(ctx context.Context, taskID string, eventID string) error {
	if strings.TrimSpace(taskID) == "" {
		return errors.New("task_id is required")
	}
	if strings.TrimSpace(eventID) == "" {
		return errors.New("event_id is required")
	}
	_, err := store.db.ExecContext(
		ctx,
		`INSERT OR IGNORE INTO dispatched_event_ids (task_id, event_id, dispatched_at, work_item_id)
		VALUES (?, ?, ?, (SELECT work_item_id FROM task_assignments WHERE task_id = ?))`,
		taskID,
		eventID,
		formatTimestamp(time.Now()),
		taskID,
	)
	return err
}

func (store *Store) HasDispatchedEventID(ctx context.Context, taskID string, eventID string) (bool, error) {
	if strings.TrimSpace(taskID) == "" {
		return false, errors.New("task_id is required")
	}
	if strings.TrimSpace(eventID) == "" {
		return false, errors.New("event_id is required")
	}
	return exists(store.db.QueryRowContext(
		ctx,
		`SELECT 1 FROM dispatched_event_ids WHERE task_id = ? AND event_id = ?`,
		taskID,
		eventID,
	))
}

func (store *Store) StageEgressEvent(ctx context.Context, egressMessage contracts.EgressQueueMessage) error {
	if err := egressMessage.Validate(); err != nil {
		return err
	}
	if egressMessage.Sequence == nil {
		return errors.New("sequence is required")
	}
	payload, err := json.Marshal(egressMessage)
	if err != nil {
		return err
	}
	tx, err := store.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer rollbackUnlessCommitted(tx)

	if _, err := tx.ExecContext(
		ctx,
		`INSERT OR IGNORE INTO staged_egress_events (
			task_id,
			event_id,
			sequence,
			payload_json,
			created_at,
			work_item_id
		)
		VALUES (?, ?, ?, ?, ?, (SELECT work_item_id FROM task_assignments WHERE task_id = ?))`,
		egressMessage.TaskID,
		egressMessage.EventID,
		*egressMessage.Sequence,
		string(payload),
		formatTimestamp(time.Now()),
		egressMessage.TaskID,
	); err != nil {
		return err
	}
	if _, err := tx.ExecContext(
		ctx,
		`INSERT OR IGNORE INTO egress_sequence_state (task_id, next_sequence)
		VALUES (?, 0)`,
		egressMessage.TaskID,
	); err != nil {
		return err
	}
	return tx.Commit()
}

func (store *Store) ExpectedSequence(ctx context.Context, taskID string) (int, error) {
	if strings.TrimSpace(taskID) == "" {
		return 0, errors.New("task_id is required")
	}
	var nextSequence int
	err := store.db.QueryRowContext(
		ctx,
		`SELECT next_sequence FROM egress_sequence_state WHERE task_id = ?`,
		taskID,
	).Scan(&nextSequence)
	if err == nil {
		return nextSequence, nil
	}
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return 0, err
}

func (store *Store) GetStagedEventBySequence(ctx context.Context, taskID string, sequence int) (*StagedEgressRecord, error) {
	if strings.TrimSpace(taskID) == "" {
		return nil, errors.New("task_id is required")
	}
	if sequence < 0 {
		return nil, errors.New("sequence must be non-negative")
	}
	var payload string
	var createdAt string
	record := StagedEgressRecord{}
	err := store.db.QueryRowContext(
		ctx,
		`SELECT task_id, event_id, sequence, payload_json, created_at
		FROM staged_egress_events
		WHERE task_id = ? AND sequence = ?`,
		taskID,
		sequence,
	).Scan(&record.TaskID, &record.EventID, &record.Sequence, &payload, &createdAt)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	egressMessage, err := contracts.DecodeEgressQueueMessage([]byte(payload))
	if err != nil {
		return nil, err
	}
	parsedCreatedAt, err := parseTimestamp(createdAt)
	if err != nil {
		return nil, fmt.Errorf("parse staged_egress_events.created_at: %w", err)
	}
	record.EgressMessage = egressMessage
	record.CreatedAt = parsedCreatedAt
	return &record, nil
}

func (store *Store) MarkStagedEventDispatched(ctx context.Context, taskID string, eventID string, sequence int) error {
	if strings.TrimSpace(taskID) == "" {
		return errors.New("task_id is required")
	}
	if strings.TrimSpace(eventID) == "" {
		return errors.New("event_id is required")
	}
	if sequence < 0 {
		return errors.New("sequence must be non-negative")
	}
	tx, err := store.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer rollbackUnlessCommitted(tx)

	if _, err := tx.ExecContext(
		ctx,
		`DELETE FROM staged_egress_events
		WHERE task_id = ? AND event_id = ? AND sequence = ?`,
		taskID,
		eventID,
		sequence,
	); err != nil {
		return err
	}
	if _, err := tx.ExecContext(
		ctx,
		`INSERT INTO egress_sequence_state (task_id, next_sequence)
		VALUES (?, ?)
		ON CONFLICT(task_id) DO UPDATE SET
			next_sequence = CASE
				WHEN egress_sequence_state.next_sequence <= excluded.next_sequence
				THEN excluded.next_sequence
				ELSE egress_sequence_state.next_sequence
			END`,
		taskID,
		sequence+1,
	); err != nil {
		return err
	}
	return tx.Commit()
}

func rollbackUnlessCommitted(tx *sql.Tx) {
	_ = tx.Rollback()
}

func scanAll[T any](rows *sql.Rows, scan func(rowScanner) (T, error)) ([]T, error) {
	records := []T{}
	for rows.Next() {
		record, err := scan(rows)
		if err != nil {
			return nil, err
		}
		records = append(records, record)
	}
	return records, rows.Err()
}

// optional reports a missing row as a nil record rather than an error.
func optional[T any](record T, err error) (*T, error) {
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &record, nil
}

// exists runs a SELECT 1 lookup.
func exists(row *sql.Row) (bool, error) {
	var found int
	err := row.Scan(&found)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

// randomID returns prefix followed by n random bytes in hex. crypto/rand.Read
// cannot fail since Go 1.24, so there is no error to return.
func randomID(prefix string, n int) string {
	buffer := make([]byte, n)
	_, _ = rand.Read(buffer)
	return prefix + hex.EncodeToString(buffer)
}

func formatTimestamp(value time.Time) string {
	return value.UTC().Format(time.RFC3339Nano)
}

func parseTimestamp(value string) (time.Time, error) {
	parsed, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		return time.Time{}, err
	}
	return parsed.UTC(), nil
}

func nullableString(value *string) any {
	if value == nil {
		return nil
	}
	return *value
}

func nullStringPointer(value sql.NullString) *string {
	if !value.Valid {
		return nil
	}
	return &value.String
}

const telegramAttachmentSelectColumns = `SELECT
			attachment_path,
			attachment_uri,
			task_id,
			envelope_id,
			created_at,
			eligible_after,
			deleted_at,
			cleanup_attempts,
			last_cleanup_error`

func scanTelegramAttachmentRecord(scanner rowScanner) (TelegramAttachmentRecord, error) {
	var createdAt string
	var eligibleAfter, deletedAt, lastCleanupError sql.NullString
	record := TelegramAttachmentRecord{}
	if err := scanner.Scan(
		&record.AttachmentPath,
		&record.AttachmentURI,
		&record.TaskID,
		&record.EnvelopeID,
		&createdAt,
		&eligibleAfter,
		&deletedAt,
		&record.CleanupAttempts,
		&lastCleanupError,
	); err != nil {
		return TelegramAttachmentRecord{}, err
	}
	parsedCreatedAt, err := parseTimestamp(createdAt)
	if err != nil {
		return TelegramAttachmentRecord{}, err
	}
	record.CreatedAt = parsedCreatedAt
	if eligibleAfter.Valid {
		parsed, err := parseTimestamp(eligibleAfter.String)
		if err != nil {
			return TelegramAttachmentRecord{}, err
		}
		record.EligibleAfter = &parsed
	}
	if deletedAt.Valid {
		parsed, err := parseTimestamp(deletedAt.String)
		if err != nil {
			return TelegramAttachmentRecord{}, err
		}
		record.DeletedAt = &parsed
	}
	record.LastCleanupError = nullStringPointer(lastCleanupError)
	return record, nil
}

func trackedTelegramAttachmentPath(rawURI string, rootDir string) (string, bool) {
	parsed, err := url.Parse(rawURI)
	if err != nil || parsed.Scheme != "file" {
		return "", false
	}
	candidate, err := filepath.Abs(parsed.Path)
	if err != nil {
		return "", false
	}
	if !pathWithinRoot(candidate, rootDir) {
		return "", false
	}
	return candidate, true
}

func defaultTelegramAttachmentRoot(rootDir string) string {
	if strings.TrimSpace(rootDir) == "" {
		return filepath.Join(os.TempDir(), "chatting-telegram-attachments")
	}
	return rootDir
}

func pathWithinRoot(candidate string, rootDir string) bool {
	relative, err := filepath.Rel(rootDir, candidate)
	if err != nil {
		return false
	}
	return relative == "." || (!strings.HasPrefix(relative, ".."+string(filepath.Separator)) && relative != "..")
}

func (store *Store) markTelegramAttachmentDeleted(ctx context.Context, attachmentPath string) error {
	_, err := store.db.ExecContext(
		ctx,
		`UPDATE telegram_attachment_ledger
		SET deleted_at = ?, last_cleanup_error = NULL
		WHERE attachment_path = ?`,
		formatTimestamp(time.Now()),
		attachmentPath,
	)
	return err
}

func (store *Store) markTelegramAttachmentCleanupFailed(ctx context.Context, attachmentPath string, cleanupError string) error {
	_, err := store.db.ExecContext(
		ctx,
		`UPDATE telegram_attachment_ledger
		SET cleanup_attempts = cleanup_attempts + 1, last_cleanup_error = ?
		WHERE attachment_path = ?`,
		cleanupError,
		attachmentPath,
	)
	return err
}
