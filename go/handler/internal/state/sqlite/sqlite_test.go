package sqlite

import (
	"context"
	"database/sql"
	"net/url"
	"path/filepath"
	"testing"

	"github.com/EdwardSalkeld/chatting/go/handler/internal/contracts"
	"github.com/EdwardSalkeld/chatting/go/handler/internal/testutil"
	_ "modernc.org/sqlite"
)

func TestCompletionEventAndTaskCommitTogether(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t)
	task := testTaskMessage(t)
	if err := store.RecordTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.Exec(`CREATE TRIGGER fail_completion BEFORE INSERT ON completed_task_ledger BEGIN SELECT RAISE(ABORT, 'injected'); END`); err != nil {
		t.Fatal(err)
	}
	if err := store.CompleteStagedEvent(ctx, task.TaskID, task.Envelope.ID, task.TraceID, "evt:completion"); err == nil {
		t.Fatal("expected injected failure")
	}
	if found, err := store.HasDispatchedEventID(ctx, task.TaskID, "evt:completion"); err != nil || found {
		t.Fatalf("event after rollback = %v, %v", found, err)
	}
	if taskRow, err := store.GetTask(ctx, task.TaskID); err != nil || taskRow == nil {
		t.Fatalf("task after rollback = %v, %v", taskRow, err)
	}
	if _, err := store.db.Exec(`DROP TRIGGER fail_completion`); err != nil {
		t.Fatal(err)
	}
	if err := store.CompleteStagedEvent(ctx, task.TaskID, task.Envelope.ID, task.TraceID, "evt:completion"); err != nil {
		t.Fatal(err)
	}
	if found, err := store.HasDispatchedEventID(ctx, task.TaskID, "evt:completion"); err != nil || !found {
		t.Fatalf("event after commit = %v, %v", found, err)
	}
	if completed, err := store.IsTaskCompleted(ctx, task.TaskID, task.Envelope.ID); err != nil || !completed {
		t.Fatalf("completed = %v, %v", completed, err)
	}
}

func TestDedupeKeysAreScopedBySource(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t)
	if seen, err := store.Seen(ctx, "email", "message-1"); err != nil || seen {
		t.Fatalf("new key seen=%v err=%v", seen, err)
	}
	for i := 0; i < 2; i++ {
		if err := store.MarkSeen(ctx, "email", "message-1"); err != nil {
			t.Fatal(err)
		}
	}
	emailSeen, err := store.Seen(ctx, "email", "message-1")
	if err != nil || !emailSeen {
		t.Fatalf("email key seen=%v err=%v", emailSeen, err)
	}
	if telegramSeen, err := store.Seen(ctx, "telegram", "message-1"); err != nil || telegramSeen {
		t.Fatal("dedupe key leaked across source")
	}
}

func TestTelegramChatRegistryUpsertsObservedMetadata(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t)
	firstSeenAt := testutil.MustTime(t, "2026-05-21T06:40:00Z")
	firstMessageAt := testutil.MustTime(t, "2026-05-21T06:39:30Z")
	updatedAt := testutil.MustTime(t, "2026-05-21T06:45:00Z")
	title := "Build Tests"
	if err := store.RecordTelegramChat(ctx, TelegramChatObservation{
		ChatID: "-100123", Title: &title, UpdateID: 1001, UpdateKind: "message",
		MessageDate: &firstMessageAt, RetrievedAt: firstSeenAt,
	}); err != nil {
		t.Fatal(err)
	}
	// A later update without metadata must not erase what was observed earlier.
	if err := store.RecordTelegramChat(ctx, TelegramChatObservation{
		ChatID: "-100123", UpdateID: 1002, UpdateKind: "my_chat_member", RetrievedAt: updatedAt,
	}); err != nil {
		t.Fatal(err)
	}
	var titleValue, lastMessageAt sql.NullString
	var firstSeen, lastRetrieved, lastUpdateKind string
	var lastUpdateID int64
	if err := store.db.QueryRowContext(ctx,
		`SELECT title, first_seen_at, last_retrieved_at, last_message_at, last_update_id, last_update_kind
		FROM telegram_chat_registry WHERE chat_id = ?`, "-100123",
	).Scan(&titleValue, &firstSeen, &lastRetrieved, &lastMessageAt, &lastUpdateID, &lastUpdateKind); err != nil {
		t.Fatal(err)
	}
	if titleValue.String != title || firstSeen != formatTimestamp(firstSeenAt) || lastRetrieved != formatTimestamp(updatedAt) ||
		lastMessageAt.String != formatTimestamp(firstMessageAt) || lastUpdateID != 1002 || lastUpdateKind != "my_chat_member" {
		t.Fatalf("registry row = %v %s %s %v %d %s", titleValue, firstSeen, lastRetrieved, lastMessageAt, lastUpdateID, lastUpdateKind)
	}
}

func TestOpenDropsRetiredGitHubCheckpointTable(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "state.db")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE github_assignment_checkpoints (scope_key TEXT PRIMARY KEY, event_id TEXT NOT NULL);
		INSERT INTO github_assignment_checkpoints VALUES ('scope', 'AE_1')`); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	store := openStoreAt(t, dbPath)
	var count int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE name = 'github_assignment_checkpoints'`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("github_assignment_checkpoints still exists: %d %v", count, err)
	}
}

func TestTaskCompletionIsScopedToEnvelopeAndSurvivesIngressReplay(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t)
	taskMessage := testTaskMessage(t)
	if err := store.RecordTask(ctx, taskMessage); err != nil {
		t.Fatal(err)
	}
	record, err := store.GetTask(ctx, taskMessage.TaskID)
	if err != nil || record == nil || record.TaskMessage.Envelope.ReplyChannel.Target != "alice@example.com" {
		t.Fatalf("task record = %#v err=%v", record, err)
	}
	if err := store.MarkTaskCompleted(ctx, taskMessage.TaskID, taskMessage.Envelope.ID, taskMessage.TraceID); err != nil {
		t.Fatal(err)
	}
	if openTask, err := store.GetTask(ctx, taskMessage.TaskID); err != nil || openTask != nil {
		t.Fatalf("completed task remained open: %#v %v", openTask, err)
	}
	if completed, err := store.IsTaskCompleted(ctx, taskMessage.TaskID, taskMessage.Envelope.ID); err != nil || !completed {
		t.Fatal("same task/envelope pair was not completed")
	}
	if completed, err := store.IsTaskCompleted(ctx, taskMessage.TaskID, "email:other"); err != nil || completed {
		t.Fatal("completion leaked to a different envelope id")
	}
	if err := store.RecordTask(ctx, taskMessage); err != nil {
		t.Fatal(err)
	}
	if completed, err := store.IsTaskCompleted(ctx, taskMessage.TaskID, taskMessage.Envelope.ID); err != nil || !completed {
		t.Fatal("ingress replay cleared prior completion")
	}
}

func TestDispatchedEventIDCheckpointIsIdempotentAndScopedByTask(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t)
	for i := 0; i < 2; i++ {
		if err := store.MarkDispatchedEventID(ctx, "task:email:1", "evt:1"); err != nil {
			t.Fatal(err)
		}
	}
	if dispatched, err := store.HasDispatchedEventID(ctx, "task:email:1", "evt:1"); err != nil || !dispatched {
		t.Fatal("event id was not marked dispatched")
	}
	if dispatched, err := store.HasDispatchedEventID(ctx, "task:email:other", "evt:1"); err != nil || dispatched {
		t.Fatal("event id checkpoint leaked across tasks")
	}
}

func TestStagedEgressEventsAdvanceSequenceWhenMarkedDispatched(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t)
	taskMessage := testTaskMessage(t)
	second := testEgressMessage(t, taskMessage, 1, "evt:task:email:1:1", "second", "message")
	first := testEgressMessage(t, taskMessage, 0, "evt:task:email:1:0", "first", "message")

	if err := store.StageEgressEvent(ctx, second); err != nil {
		t.Fatal(err)
	}
	expected, err := store.ExpectedSequence(ctx, taskMessage.TaskID)
	if err != nil {
		t.Fatal(err)
	}
	if expected != 0 {
		t.Fatalf("expected sequence after staging second = %d", expected)
	}
	stagedSecond, err := store.GetStagedEventBySequence(ctx, taskMessage.TaskID, 1)
	if err != nil {
		t.Fatal(err)
	}
	if stagedSecond == nil {
		t.Fatal("second event was not staged")
	}
	if gotBody := derefString(stagedSecond.EgressMessage.Message.Body); gotBody != "second" {
		t.Fatalf("staged second body = %q", gotBody)
	}
	if err := store.StageEgressEvent(ctx, first); err != nil {
		t.Fatal(err)
	}
	if err := store.MarkStagedEventDispatched(ctx, first.TaskID, first.EventID, *first.Sequence); err != nil {
		t.Fatal(err)
	}

	expected, err = store.ExpectedSequence(ctx, taskMessage.TaskID)
	if err != nil {
		t.Fatal(err)
	}
	if expected != 1 {
		t.Fatalf("expected sequence after dispatching first = %d", expected)
	}
	stagedFirst, err := store.GetStagedEventBySequence(ctx, taskMessage.TaskID, 0)
	if err != nil {
		t.Fatal(err)
	}
	if stagedFirst != nil {
		t.Fatalf("first event remained staged: %#v", stagedFirst)
	}
	if err := store.MarkStagedEventDispatched(ctx, second.TaskID, second.EventID, *second.Sequence); err != nil {
		t.Fatal(err)
	}
	expected, err = store.ExpectedSequence(ctx, taskMessage.TaskID)
	if err != nil {
		t.Fatal(err)
	}
	if expected != 2 {
		t.Fatalf("expected sequence after dispatching second = %d", expected)
	}
}

func TestCompletionEventsCanBeStagedAndCompletionClearsEgressState(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t)
	taskMessage := testTaskMessage(t)
	completion := testEgressMessage(t, taskMessage, 0, "evt:task:email:1:completion", "done", "completion")

	if err := store.RecordTask(ctx, taskMessage); err != nil {
		t.Fatal(err)
	}
	if err := store.StageEgressEvent(ctx, completion); err != nil {
		t.Fatal(err)
	}
	if err := store.MarkTaskCompleted(ctx, taskMessage.TaskID, taskMessage.Envelope.ID, taskMessage.TraceID); err != nil {
		t.Fatal(err)
	}

	staged, err := store.GetStagedEventBySequence(ctx, taskMessage.TaskID, 0)
	if err != nil {
		t.Fatal(err)
	}
	if staged != nil {
		t.Fatalf("completion did not clear staged event: %#v", staged)
	}
	expected, err := store.ExpectedSequence(ctx, taskMessage.TaskID)
	if err != nil {
		t.Fatal(err)
	}
	if expected != 0 {
		t.Fatalf("completion did not clear sequence state, got %d", expected)
	}
}

func openTestStore(t *testing.T) *Store {
	t.Helper()
	return openStoreAt(t, filepath.Join(t.TempDir(), "state.db"))
}

func openStoreAt(t *testing.T, dbPath string) *Store {
	t.Helper()
	store, err := Open(context.Background(), dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Fatal(err)
		}
	})
	return store
}

func testTaskMessage(t *testing.T) contracts.TaskQueueMessage {
	t.Helper()
	name := "message.txt"
	actor := "alice@example.com"
	return contracts.NewTaskQueueMessage(contracts.TaskEnvelope{
		SchemaVersion: contracts.SchemaVersion,
		ID:            "email:1",
		Source:        "email",
		ReceivedAt:    contracts.NewTimestamp(testutil.MustTime(t, "2026-03-06T11:00:00Z")),
		Actor:         &actor,
		Content:       "hello from sqlite state",
		Attachments: []contracts.AttachmentRef{{
			URI:  "file:///tmp/message.txt",
			Name: &name,
		}},
		ContextRefs: []string{"repo:/workspace/chatting"},
		PromptContext: &contracts.PromptContext{
			GlobalInstructions:       []string{"Keep replies concise."},
			ReplyChannelInstructions: []string{"Use email formatting."},
		},
		ReplyChannel: contracts.ReplyChannel{
			Type:     "email",
			Target:   "alice@example.com",
			Metadata: map[string]any{"thread_id": "thread-1"},
		},
		DedupeKey: "email:1",
	}, "trace:email:1", testutil.MustTime(t, "2026-03-06T11:00:01Z"))
}

func testEgressMessage(
	t *testing.T,
	taskMessage contracts.TaskQueueMessage,
	sequence int,
	eventID string,
	body string,
	eventKind string,
) contracts.EgressQueueMessage {
	t.Helper()
	return contracts.EgressQueueMessage{
		SchemaVersion: contracts.SchemaVersion,
		MessageType:   contracts.EgressMessageTypeV2,
		TaskID:        taskMessage.TaskID,
		EnvelopeID:    taskMessage.Envelope.ID,
		TraceID:       taskMessage.TraceID,
		EventID:       eventID,
		EventKind:     eventKind,
		EmittedAt:     contracts.NewTimestamp(testutil.MustTime(t, "2026-03-06T12:00:00Z")),
		Message: contracts.OutboundMessage{
			Channel: "email",
			Target:  "alice@example.com",
			Body:    &body,
		},
		Sequence: &sequence,
	}
}

func derefString(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

func fileURIForTest(path string) string {
	return (&url.URL{Scheme: "file", Path: filepath.ToSlash(path)}).String()
}
