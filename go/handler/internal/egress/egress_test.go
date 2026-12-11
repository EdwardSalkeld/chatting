package egress

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/EdwardSalkeld/chatting/go/handler/internal/connectors/heartbeat"
	"github.com/EdwardSalkeld/chatting/go/handler/internal/contracts"
	"github.com/EdwardSalkeld/chatting/go/handler/internal/dispatch"
	sqlitestate "github.com/EdwardSalkeld/chatting/go/handler/internal/state/sqlite"
	"github.com/EdwardSalkeld/chatting/go/handler/internal/testutil"
)

func TestHandleAllowsFinalChannelWhenEnvelopeReplyChannelAllowed(t *testing.T) {
	task := testTaskMessage(t)
	state := newFakeState()
	state.addTask(task)
	dispatcher := &recordingDispatcher{}
	engine := newTestEngine(t, state, dispatcher)
	message := testEgressMessage(t, task, nil, "evt:final:1", "incremental")
	message.Message.Channel = "final"
	message.Message.Target = "unused"

	result, err := engine.Handle(context.Background(), message)
	if err != nil {
		t.Fatal(err)
	}
	if result.Status != StatusDispatched {
		t.Fatalf("result = %#v", result)
	}
	if len(dispatcher.messages) != 1 {
		t.Fatalf("dispatch count = %d", len(dispatcher.messages))
	}
}

func TestHandleAllowsInternalHeartbeatLogPongWhenLogDisallowed(t *testing.T) {
	task := contracts.NewTaskQueueMessage(
		heartbeat.BuildEnvelope(1, testutil.MustTime(t, "2026-03-09T12:00:00Z")),
		"trace:internal-heartbeat:1",
		testutil.MustTime(t, "2026-03-09T12:00:01Z"),
	)
	state := newFakeState()
	state.addTask(task)
	dispatcher := &recordingDispatcher{}
	engine := newTestEngine(t, state, dispatcher)
	message := testEgressMessage(t, task, intPtr(0), "evt:heartbeat:0", "message")
	message.Message.Channel = "log"
	message.Message.Target = "heartbeat"
	message.Message.Body = stringPtr(`{"kind":"heartbeat_pong"}`)

	result, err := engine.Handle(context.Background(), message)
	if err != nil {
		t.Fatal(err)
	}
	if result.Status != StatusDispatched {
		t.Fatalf("result = %#v", result)
	}
	if len(dispatcher.messages) != 1 {
		t.Fatalf("dispatch count = %d", len(dispatcher.messages))
	}
}

func TestHandleDispatchesUnsequencedIncrementalAndDedupesReplay(t *testing.T) {
	task := testTaskMessage(t)
	state := newFakeState()
	state.addTask(task)
	dispatcher := &recordingDispatcher{}
	engine := newTestEngine(t, state, dispatcher)
	message := testEgressMessage(t, task, nil, "evt:incremental:1", "incremental")

	result, err := engine.Handle(context.Background(), message)
	if err != nil {
		t.Fatal(err)
	}
	if result.Status != StatusDispatched {
		t.Fatalf("result = %#v", result)
	}
	if len(dispatcher.messages) != 1 {
		t.Fatalf("dispatch count = %d", len(dispatcher.messages))
	}

	result, err = engine.Handle(context.Background(), message)
	if err != nil {
		t.Fatal(err)
	}
	if result.Status != StatusDeduped {
		t.Fatalf("replay result = %#v", result)
	}
	if len(dispatcher.messages) != 1 {
		t.Fatalf("replay dispatch count = %d", len(dispatcher.messages))
	}
}

func TestHandleAppliesCompletionAfterEarlierSequencedMessages(t *testing.T) {
	task := testTaskMessage(t)
	state := newFakeState()
	state.addTask(task)
	dispatcher := &recordingDispatcher{}
	engine := newTestEngine(t, state, dispatcher)
	first := testEgressMessage(t, task, intPtr(0), "evt:0", "message")
	completion := testEgressMessage(t, task, intPtr(1), "evt:completion", "completion")

	result, err := engine.Handle(context.Background(), completion)
	if err != nil {
		t.Fatal(err)
	}
	if result.Status != StatusStaged {
		t.Fatalf("completion staged result = %#v", result)
	}
	result, err = engine.Handle(context.Background(), first)
	if err != nil {
		t.Fatal(err)
	}
	if result.Status != StatusCompleted {
		t.Fatalf("completion flush result = %#v", result)
	}
	if len(dispatcher.messages) != 1 {
		t.Fatalf("dispatch count = %d", len(dispatcher.messages))
	}
	if state.completed[task.TaskID] != task.Envelope.ID {
		t.Fatalf("completed envelope = %q", state.completed[task.TaskID])
	}
}

func TestHandleReturnsDispatchErrorWithoutMarkingEvent(t *testing.T) {
	task := testTaskMessage(t)
	state := newFakeState()
	state.addTask(task)
	engine := newTestEngine(t, state, &recordingDispatcher{err: errors.New("send failed")})

	_, err := engine.Handle(context.Background(), testEgressMessage(t, task, nil, "evt:incremental:1", "incremental"))
	if err == nil {
		t.Fatal("expected dispatch error")
	}
	if state.dispatched[task.TaskID]["evt:incremental:1"] {
		t.Fatal("failed dispatch was marked dispatched")
	}
}

func TestHandleDropsAndNotifiesOnUnsequencedDispatchFailure(t *testing.T) {
	task := testTaskMessage(t)
	state := newFakeState()
	state.addTask(task)
	reason := "telegram_reaction_failed description=Bad Request: REACTION_INVALID"
	dispatcher := &recordingDispatcher{err: dispatch.MessageDispatchError{ReasonCode: reason}}
	var notified []string
	engine := newTestEngineWithState(t, state, dispatcher,
		func(_ context.Context, message contracts.EgressQueueMessage, reasonCode string) {
			notified = append(notified, message.EventID+"|"+reasonCode)
		},
	)

	result, err := engine.Handle(context.Background(), testEgressMessage(t, task, nil, "evt:incremental:1", "incremental"))
	if err != nil {
		t.Fatalf("dispatch failure must not crash the handler: %v", err)
	}
	if result.Status != StatusDropped || result.Reason != "dispatch_failed" {
		t.Fatalf("result = %#v", result)
	}
	if want := []string{"evt:incremental:1|" + reason}; !reflect.DeepEqual(notified, want) {
		t.Fatalf("notified = %#v, want %#v", notified, want)
	}
	if !state.dispatched[task.TaskID]["evt:incremental:1"] {
		t.Fatal("dropped event should be marked dispatched to avoid reprocessing")
	}
}

func TestHandleDropsUnsequencedSendToUnconfiguredChannel(t *testing.T) {
	task := testTaskMessage(t)
	state := newFakeState()
	state.addTask(task)
	var notified []string
	engine := newTestEngineWithState(t, state, &recordingDispatcher{err: dispatch.ErrChannelNotConfigured},
		func(_ context.Context, message contracts.EgressQueueMessage, reasonCode string) {
			notified = append(notified, message.EventID+"|"+reasonCode)
		},
	)

	logged := captureLog(t, func() {
		result, err := engine.Handle(context.Background(), testEgressMessage(t, task, nil, "evt:incremental:1", "incremental"))
		if err != nil {
			t.Fatalf("unconfigured channel must be a drop, not an infrastructure error: %v", err)
		}
		if result.Status != StatusDropped || result.Reason != dispatch.ReasonChannelNotConfigured {
			t.Fatalf("result = %#v", result)
		}
	})

	if want := []string{"evt:incremental:1|channel_not_configured"}; !reflect.DeepEqual(notified, want) {
		t.Fatalf("notified = %#v, want %#v", notified, want)
	}
	if !strings.Contains(logged, "egress_message_dropped") || !strings.Contains(logged, "reason=channel_not_configured") {
		t.Fatalf("loud drop log missing, got %q", logged)
	}
	if state.dispatched[task.TaskID]["evt:incremental:1"] {
		t.Fatal("undelivered event must not be marked dispatched")
	}
}

func TestFlushDropsAndContinuesOnStagedUnconfiguredChannel(t *testing.T) {
	ctx := context.Background()
	task := testTaskMessage(t)
	state := newFakeState()
	state.addTask(task)
	engine := newTestEngineWithState(t, state, &recordingDispatcher{err: dispatch.ErrChannelNotConfigured}, nil)

	result, err := engine.Handle(ctx, testEgressMessage(t, task, intPtr(0), "evt:0", "message"))
	if err != nil {
		t.Fatalf("staged unconfigured channel must not crash the flush: %v", err)
	}
	if result.Status != StatusDropped || result.Reason != dispatch.ReasonChannelNotConfigured {
		t.Fatalf("result = %#v", result)
	}
	if state.dispatched[task.TaskID]["evt:0"] {
		t.Fatal("undelivered event must not be marked dispatched")
	}
	if got, _ := state.ExpectedSequence(ctx, task.TaskID); got != 1 {
		t.Fatalf("expected sequence = %d, want 1 (must advance past the dropped event)", got)
	}
}

func TestAttachmentDispatchFailureReturnsActionableCode(t *testing.T) {
	for _, sequenced := range []bool{false, true} {
		t.Run(fmt.Sprintf("sequenced=%v", sequenced), func(t *testing.T) {
			task := testTaskMessage(t)
			state := newFakeState()
			state.addTask(task)
			dispatcher := &recordingDispatcher{err: dispatch.MessageDispatchError{ReasonCode: "telegram_attachment_send_failed description=private details"}}
			engine := newTestEngineWithState(t, state, dispatcher, nil)
			var sequence *int
			kind := "incremental"
			if sequenced {
				sequence = intPtr(0)
				kind = "message"
			}
			result, err := engine.Handle(context.Background(), testEgressMessage(t, task, sequence, "evt:attachment", kind))
			if err != nil || result.Status != StatusDropped || result.Reason != "telegram_attachment_send_failed" {
				t.Fatalf("result = %#v, err = %v", result, err)
			}
		})
	}
}

func TestSurfacedDropsFireHookAndLogLoudly(t *testing.T) {
	names := []string{"disallowed_channel", "unknown_task", "invalid_payload"}

	for _, name := range names {
		t.Run(name, func(t *testing.T) {
			var notified []string
			state := newFakeState()
			var message contracts.EgressQueueMessage
			switch name {
			case "disallowed_channel":
				task := testTaskMessage(t)
				state.addTask(task)
				message = testEgressMessage(t, task, nil, "evt:1", "incremental")
				message.Message.Channel = "telegram"
			case "unknown_task":
				message = testEgressMessage(t, testTaskMessage(t), nil, "evt:1", "incremental")
			case "invalid_payload":
				// A completion event with no sequence is a malformed payload.
				task := testTaskMessage(t)
				state.addTask(task)
				message = testEgressMessage(t, task, nil, "evt:completion", "completion")
			}
			engine := newTestEngineWithState(t, state, &recordingDispatcher{},
				func(_ context.Context, m contracts.EgressQueueMessage, reasonCode string) {
					notified = append(notified, reasonCode)
				},
			)

			logged := captureLog(t, func() {
				result, err := engine.Handle(context.Background(), message)
				if err != nil {
					t.Fatal(err)
				}
				if result.Status != StatusDropped || result.Reason != name {
					t.Fatalf("result = %#v", result)
				}
			})

			if want := []string{name}; !reflect.DeepEqual(notified, want) {
				t.Fatalf("hook fired with %#v, want %#v", notified, want)
			}
			if !strings.Contains(logged, "egress_message_dropped") || !strings.Contains(logged, "reason="+name) {
				t.Fatalf("loud drop log missing, got %q", logged)
			}
		})
	}
}

func TestCompletedTaskDropDoesNotFireHook(t *testing.T) {
	task := testTaskMessage(t)
	state := newFakeState()
	state.completed[task.TaskID] = task.Envelope.ID
	fired := false
	engine := newTestEngineWithState(t, state, &recordingDispatcher{},
		func(_ context.Context, _ contracts.EgressQueueMessage, _ string) { fired = true },
	)

	logged := captureLog(t, func() {
		result, err := engine.Handle(context.Background(), testEgressMessage(t, task, nil, "evt:1", "incremental"))
		if err != nil {
			t.Fatal(err)
		}
		if result.Status != StatusDropped || result.Reason != "completed_task" {
			t.Fatalf("result = %#v", result)
		}
	})

	if fired {
		t.Fatal("idempotency drop must not fire the operator alert hook")
	}
	if strings.Contains(logged, "egress_message_dropped") {
		t.Fatalf("completed_task must not log the error-class line, got %q", logged)
	}
	if !strings.Contains(logged, "egress_dropped_after_completion") {
		t.Fatalf("completed_task should log its informational line, got %q", logged)
	}
}

func TestFlushDropsAndContinuesOnStagedDisallowedChannel(t *testing.T) {
	ctx := context.Background()
	task := testTaskMessage(t)
	state := newFakeState()
	state.addTask(task)
	dispatcher := &recordingDispatcher{}
	notified := 0
	engine := newTestEngineWithState(t, state, dispatcher,
		func(_ context.Context, _ contracts.EgressQueueMessage, _ string) { notified++ },
	)

	// Simulate an event staged under a looser config (e.g. before a restart with a
	// stricter allowed-channels list): stage a now-disallowed channel directly, then a
	// deliverable follow-on, and drive the flush.
	disallowed := testEgressMessage(t, task, intPtr(0), "evt:0", "message")
	disallowed.Message.Channel = "telegram"
	disallowed.Message.Body = stringPtr("dropped")
	if err := state.StageEgressEvent(ctx, disallowed); err != nil {
		t.Fatal(err)
	}
	next := testEgressMessage(t, task, intPtr(1), "evt:1", "message")
	next.Message.Body = stringPtr("delivered")
	if err := state.StageEgressEvent(ctx, next); err != nil {
		t.Fatal(err)
	}

	logged := captureLog(t, func() {
		result, err := engine.Flush(ctx, task.TaskID)
		if err != nil {
			t.Fatalf("staged disallowed channel must not crash the flush: %v", err)
		}
		if result.Status != StatusDispatched {
			t.Fatalf("flush result = %#v (should end on the delivered follow-on)", result)
		}
	})
	if notified != 1 {
		t.Fatalf("notified = %d, want 1", notified)
	}
	if !strings.Contains(logged, "egress_message_dropped") || !strings.Contains(logged, "reason=disallowed_channel") {
		t.Fatalf("staged disallowed drop should log loudly, got %q", logged)
	}
	if got, _ := state.ExpectedSequence(ctx, task.TaskID); got != 2 {
		t.Fatalf("expected sequence = %d, want 2 (must advance past both staged events)", got)
	}
	if got := dispatcher.bodies(); got != "delivered" {
		t.Fatalf("dispatched bodies = %q, want %q (disallowed event must be dropped, not sent)", got, "delivered")
	}
}

func TestHandleClosesTaskWhenStagedCompletionFollowsDisallowedDrop(t *testing.T) {
	ctx := context.Background()
	task := testTaskMessage(t)
	state := newFakeState()
	state.addTask(task)
	dispatcher := &recordingDispatcher{}
	var notified []string
	engine := newTestEngineWithState(t, state, dispatcher,
		func(_ context.Context, message contracts.EgressQueueMessage, reasonCode string) {
			notified = append(notified, message.EventID+"|"+reasonCode)
		},
	)
	completion := testEgressMessage(t, task, intPtr(1), "evt:completion", "completion")
	disallowed := testEgressMessage(t, task, intPtr(0), "evt:0", "message")
	disallowed.Message.Channel = "telegram"

	result, err := engine.Handle(ctx, completion)
	if err != nil {
		t.Fatal(err)
	}
	if result.Status != StatusStaged {
		t.Fatalf("completion result = %#v", result)
	}

	logged := captureLog(t, func() {
		result, err = engine.Handle(ctx, disallowed)
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.Status != StatusDropped || result.Reason != "disallowed_channel" {
		t.Fatalf("disallowed result = %#v", result)
	}
	if want := []string{"evt:0|disallowed_channel"}; !reflect.DeepEqual(notified, want) {
		t.Fatalf("notified = %#v, want %#v", notified, want)
	}
	if strings.Count(logged, "egress_message_dropped") != 1 {
		t.Fatalf("want exactly one loud drop line, got %q", logged)
	}
	if state.completed[task.TaskID] != task.Envelope.ID {
		t.Fatal("staged completion must close the task once the dropped sequence is skipped")
	}
	if len(dispatcher.messages) != 0 {
		t.Fatalf("dispatch count = %d, want 0", len(dispatcher.messages))
	}
}

func TestInvalidSequencedEventDoesNotStrandCompletion(t *testing.T) {
	ctx := context.Background()
	task := testTaskMessage(t)
	state := newFakeState()
	state.addTask(task)
	dispatcher := &recordingDispatcher{}
	engine := newTestEngineWithState(t, state, dispatcher, nil)
	completion := testEgressMessage(t, task, intPtr(1), "evt:completion", "completion")
	if _, err := engine.Handle(ctx, completion); err != nil {
		t.Fatal(err)
	}
	invalid := testEgressMessage(t, task, intPtr(0), "evt:invalid", "message")
	invalid.Message.Target = ""
	result, err := engine.Handle(ctx, invalid)
	if err != nil || result.Status != StatusDropped || result.Reason != "invalid_payload" {
		t.Fatalf("invalid result = %#v, %v", result, err)
	}
	if state.completed[task.TaskID] != task.Envelope.ID || len(dispatcher.messages) != 0 {
		t.Fatal("completion must apply without dispatching the invalid message")
	}
}

func TestInvalidSequenceReportsDurableConsumptionOnReplay(t *testing.T) {
	ctx := context.Background()
	task := testTaskMessage(t)
	state := newFakeState()
	state.addTask(task)
	engine := newTestEngineWithState(t, state, &recordingDispatcher{}, nil)
	invalid := testEgressMessage(t, task, intPtr(1), "evt:oversized", "message")
	invalid.Message.Target = ""
	for i := 0; i < 2; i++ {
		result, err := engine.Handle(ctx, invalid)
		if err != nil || result.Metadata["sequence_consumed"] != true {
			t.Fatalf("attempt %d: %#v %v", i, result, err)
		}
	}
	other := testEgressMessage(t, task, intPtr(1), "evt:other", "message")
	other.Message.Target = ""
	result, err := engine.Handle(ctx, other)
	if err != nil || result.Metadata["sequence_consumed"] == true {
		t.Fatalf("collision: %#v %v", result, err)
	}
}

func TestInvalidEventCannotAdvanceAnotherEnvelope(t *testing.T) {
	ctx := context.Background()
	task := testTaskMessage(t)
	state := newFakeState()
	state.addTask(task)
	engine := newTestEngineWithState(t, state, &recordingDispatcher{}, nil)
	invalid := testEgressMessage(t, task, intPtr(0), "evt:invalid", "message")
	invalid.EnvelopeID = "another-envelope"
	invalid.Message.Target = ""
	if _, err := engine.Handle(ctx, invalid); err != nil {
		t.Fatal(err)
	}
	if state.expected[task.TaskID] != 0 {
		t.Fatal("mismatched envelope advanced the sequence")
	}
}

func TestInvalidEventDoesNotOverwriteStagedEvent(t *testing.T) {
	ctx := context.Background()
	task := testTaskMessage(t)
	state := newFakeState()
	state.addTask(task)
	dispatcher := &recordingDispatcher{}
	engine := newTestEngineWithState(t, state, dispatcher, nil)
	valid := testEgressMessage(t, task, intPtr(1), "evt:real", "message")
	if _, err := engine.Handle(ctx, valid); err != nil {
		t.Fatal(err)
	}
	invalid := testEgressMessage(t, task, intPtr(1), "evt:fake", "message")
	invalid.Message.Target = ""
	if _, err := engine.Handle(ctx, invalid); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Handle(ctx, testEgressMessage(t, task, intPtr(0), "evt:first", "message")); err != nil {
		t.Fatal(err)
	}
	if len(dispatcher.messages) != 2 {
		t.Fatalf("got %d deliveries, want both valid events", len(dispatcher.messages))
	}
}

func TestSQLiteInvalidRawEventUnblocksStagedCompletion(t *testing.T) {
	ctx := context.Background()
	store, err := sqlitestate.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	task := testTaskMessage(t)
	if err := store.RecordTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	engine := newTestEngineWithState(t, store, &recordingDispatcher{}, nil)
	if _, err := engine.Handle(ctx, testEgressMessage(t, task, intPtr(1), "evt:completion", "completion")); err != nil {
		t.Fatal(err)
	}
	invalid := testEgressMessage(t, task, intPtr(0), "evt:bad", "message")
	invalid.Message.Target = ""
	raw, err := json.Marshal(invalid)
	if err != nil {
		t.Fatal(err)
	}
	result, err := engine.HandleRaw(ctx, raw)
	if err != nil || result.Reason != "invalid_payload" {
		t.Fatalf("result = %#v, %v", result, err)
	}
	completed, err := store.IsTaskCompleted(ctx, task.TaskID, task.Envelope.ID)
	if err != nil || !completed {
		t.Fatalf("completion = %v, %v", completed, err)
	}
}

type failCompletionOnce struct {
	*fakeState
	failed bool
}

func (state *failCompletionOnce) CompleteStagedEvent(ctx context.Context, taskID, envelopeID, traceID, eventID string) error {
	if !state.failed {
		state.failed = true
		return errors.New("temporary database failure")
	}
	return state.fakeState.CompleteStagedEvent(ctx, taskID, envelopeID, traceID, eventID)
}

func TestCompletionFailureLeavesSequenceRetryable(t *testing.T) {
	ctx := context.Background()
	task := testTaskMessage(t)
	state := &failCompletionOnce{fakeState: newFakeState()}
	state.addTask(task)
	engine := newTestEngineWithState(t, state, &recordingDispatcher{}, nil)
	completion := testEgressMessage(t, task, intPtr(0), "evt:completion", "completion")
	if _, err := engine.Handle(ctx, completion); err == nil {
		t.Fatal("expected failed completion")
	}
	if state.expected[task.TaskID] != 0 || state.dispatched[task.TaskID][completion.EventID] {
		t.Fatal("failed completion advanced or marked event")
	}
	result, err := engine.Handle(ctx, completion)
	if err != nil || result.Status != StatusCompleted || state.completed[task.TaskID] != task.Envelope.ID {
		t.Fatalf("retry = %#v, %v", result, err)
	}
}

func TestSQLiteBackedEngineClosesTaskAfterDisallowedSequenceZero(t *testing.T) {
	ctx := context.Background()
	store, err := sqlitestate.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	task := testTaskMessage(t)
	if err := store.RecordTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	notified := 0
	engine := newTestEngineWithState(t, store, &recordingDispatcher{},
		func(_ context.Context, _ contracts.EgressQueueMessage, _ string) { notified++ },
	)
	disallowed := testEgressMessage(t, task, intPtr(0), "evt:0", "message")
	disallowed.Message.Channel = "telegram"

	for attempt := range 2 {
		result, err := engine.Handle(ctx, disallowed)
		if err != nil {
			t.Fatal(err)
		}
		if result.Status != StatusDropped || result.Reason != "disallowed_channel" {
			t.Fatalf("attempt %d result = %#v", attempt, result)
		}
	}
	if notified != 2 {
		t.Fatalf("notified = %d, want 2 (each submit is a loud drop)", notified)
	}
	if got, _ := store.ExpectedSequence(ctx, task.TaskID); got != 1 {
		t.Fatalf("expected sequence = %d, want 1", got)
	}
	if staged, _ := store.GetStagedEventBySequence(ctx, task.TaskID, 0); staged != nil {
		t.Fatalf("retried drop left a staged row behind the cursor: %#v", staged)
	}

	result, err := engine.Handle(ctx, testEgressMessage(t, task, intPtr(1), "evt:completion", "completion"))
	if err != nil {
		t.Fatal(err)
	}
	if result.Status != StatusCompleted {
		t.Fatalf("completion result = %#v", result)
	}
	if completed, _ := store.IsTaskCompleted(ctx, task.TaskID, task.Envelope.ID); !completed {
		t.Fatal("task must be completed")
	}
}

func TestFlushDropsAndContinuesOnSequencedDispatchFailure(t *testing.T) {
	task := testTaskMessage(t)
	state := newFakeState()
	state.addTask(task)
	dispatcher := &recordingDispatcher{err: dispatch.MessageDispatchError{ReasonCode: "telegram_send_failed description=Bad Request: chat not found"}}
	notified := 0
	engine := newTestEngineWithState(t, state, dispatcher,
		func(_ context.Context, _ contracts.EgressQueueMessage, _ string) { notified++ },
	)
	first := testEgressMessage(t, task, intPtr(0), "evt:0", "message")
	first.Message.Body = stringPtr("first")

	result, err := engine.Handle(context.Background(), first)
	if err != nil {
		t.Fatalf("sequenced dispatch failure must not crash the handler: %v", err)
	}
	if result.Status != StatusDropped || result.Reason != "dispatch_failed" {
		t.Fatalf("result = %#v", result)
	}
	if notified != 1 {
		t.Fatalf("notified = %d, want 1", notified)
	}
	if got, _ := state.ExpectedSequence(context.Background(), task.TaskID); got != 1 {
		t.Fatalf("expected sequence = %d, want 1 (must advance past the dropped event)", got)
	}
}

func TestSQLiteBackedEnginePersistsStagingAndDedupe(t *testing.T) {
	ctx := context.Background()
	store, err := sqlitestate.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	task := testTaskMessage(t)
	if err := store.RecordTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	dispatcher := &recordingDispatcher{}
	engine := newTestEngineWithState(t, store, dispatcher, nil)
	second := testEgressMessage(t, task, intPtr(1), "evt:1", "message")
	second.Message.Body = stringPtr("second")
	first := testEgressMessage(t, task, intPtr(0), "evt:0", "message")
	first.Message.Body = stringPtr("first")

	result, err := engine.Handle(ctx, second)
	if err != nil {
		t.Fatal(err)
	}
	if result.Status != StatusStaged {
		t.Fatalf("out-of-order result = %#v", result)
	}
	result, err = engine.Handle(ctx, first)
	if err != nil {
		t.Fatal(err)
	}
	if result.Status != StatusDispatched {
		t.Fatalf("flush result = %#v", result)
	}
	if got := dispatcher.bodies(); got != "first|second" {
		t.Fatalf("dispatch order = %q", got)
	}

	replayResult, err := engine.Handle(ctx, second)
	if err != nil {
		t.Fatal(err)
	}
	if replayResult.Status != StatusDeduped {
		t.Fatalf("replay result = %#v", replayResult)
	}
	if got := dispatcher.bodies(); got != "first|second" {
		t.Fatalf("replay dispatch order = %q", got)
	}
}

type fakeState struct {
	tasks      map[string]TaskRecord
	completed  map[string]string
	dispatched map[string]map[string]bool
	staged     map[string]map[int]StagedRecord
	expected   map[string]int
}

func newFakeState() *fakeState {
	return &fakeState{
		tasks:      map[string]TaskRecord{},
		completed:  map[string]string{},
		dispatched: map[string]map[string]bool{},
		staged:     map[string]map[int]StagedRecord{},
		expected:   map[string]int{},
	}
}

func (state *fakeState) addTask(task contracts.TaskQueueMessage) {
	state.tasks[task.TaskID] = TaskRecord{
		TaskID:      task.TaskID,
		EnvelopeID:  task.Envelope.ID,
		TraceID:     task.TraceID,
		TaskMessage: task,
	}
}

func (state *fakeState) GetTask(_ context.Context, taskID string) (*TaskRecord, error) {
	record, ok := state.tasks[taskID]
	if !ok {
		return nil, nil
	}
	return &record, nil
}

func (state *fakeState) IsTaskCompleted(_ context.Context, taskID string, envelopeID string) (bool, error) {
	return state.completed[taskID] == envelopeID, nil
}

func (state *fakeState) CompleteStagedEvent(ctx context.Context, taskID, envelopeID, _ string, eventID string) error {
	if err := state.MarkDispatchedEventID(ctx, taskID, eventID); err != nil {
		return err
	}
	state.completed[taskID] = envelopeID
	delete(state.tasks, taskID)
	delete(state.staged, taskID)
	delete(state.expected, taskID)
	return nil
}

func (state *fakeState) HasDispatchedEventID(_ context.Context, taskID string, eventID string) (bool, error) {
	return state.dispatched[taskID][eventID], nil
}

func (state *fakeState) MarkDispatchedEventID(_ context.Context, taskID string, eventID string) error {
	if state.dispatched[taskID] == nil {
		state.dispatched[taskID] = map[string]bool{}
	}
	state.dispatched[taskID][eventID] = true
	return nil
}

func (state *fakeState) StageEgressEvent(_ context.Context, message contracts.EgressQueueMessage) error {
	if state.staged[message.TaskID] == nil {
		state.staged[message.TaskID] = map[int]StagedRecord{}
	}
	state.staged[message.TaskID][*message.Sequence] = StagedRecord{
		TaskID:        message.TaskID,
		EventID:       message.EventID,
		Sequence:      *message.Sequence,
		EgressMessage: message,
	}
	return nil
}

func (state *fakeState) ExpectedSequence(_ context.Context, taskID string) (int, error) {
	return state.expected[taskID], nil
}

func (state *fakeState) GetStagedEventBySequence(_ context.Context, taskID string, sequence int) (*StagedRecord, error) {
	record, ok := state.staged[taskID][sequence]
	if !ok {
		return nil, nil
	}
	return &record, nil
}

func (state *fakeState) MarkStagedEventDispatched(_ context.Context, taskID string, _ string, sequence int) error {
	delete(state.staged[taskID], sequence)
	if state.expected[taskID] <= sequence {
		state.expected[taskID] = sequence + 1
	}
	return nil
}

type recordingDispatcher struct {
	messages []contracts.OutboundMessage
	err      error
	result   *contracts.OutboundMessage
}

func (dispatcher *recordingDispatcher) Dispatch(_ context.Context, message contracts.OutboundMessage, _ contracts.TaskEnvelope) (*contracts.OutboundMessage, error) {
	if dispatcher.err != nil {
		return nil, dispatcher.err
	}
	dispatcher.messages = append(dispatcher.messages, message)
	if dispatcher.result != nil {
		return dispatcher.result, nil
	}
	return &message, nil
}

func (dispatcher *recordingDispatcher) bodies() string {
	result := ""
	for index, message := range dispatcher.messages {
		if index > 0 {
			result += "|"
		}
		if message.Body != nil {
			result += *message.Body
		}
	}
	return result
}

func newTestEngine(t *testing.T, state *fakeState, dispatcher *recordingDispatcher) *Engine {
	t.Helper()
	if dispatcher == nil {
		dispatcher = &recordingDispatcher{}
	}
	return newTestEngineWithState(t, state, dispatcher, nil)
}

func newTestEngineWithState(t *testing.T, state State, dispatcher *recordingDispatcher, onDrop func(context.Context, contracts.EgressQueueMessage, string)) *Engine {
	t.Helper()
	engine, err := New(state, dispatcher, Config{AllowedChannels: []string{"email"}, OnDrop: onDrop})
	if err != nil {
		t.Fatal(err)
	}
	return engine
}

func testTaskMessage(t *testing.T) contracts.TaskQueueMessage {
	t.Helper()
	actor := "alice@example.com"
	return contracts.NewTaskQueueMessage(contracts.TaskEnvelope{
		SchemaVersion: contracts.SchemaVersion,
		ID:            "email:1",
		Source:        "email",
		ReceivedAt:    contracts.NewTimestamp(testutil.MustTime(t, "2026-03-06T11:00:00Z")),
		Actor:         &actor,
		Content:       "hello from egress tests",
		ReplyChannel: contracts.ReplyChannel{
			Type:   "email",
			Target: "alice@example.com",
		},
		DedupeKey: "email:1",
	}, "trace:email:1", testutil.MustTime(t, "2026-03-06T11:00:01Z"))
}

func testEgressMessage(t *testing.T, task contracts.TaskQueueMessage, sequence *int, eventID string, eventKind string) contracts.EgressQueueMessage {
	t.Helper()
	body := "hello"
	return contracts.EgressQueueMessage{
		SchemaVersion: contracts.SchemaVersion,
		MessageType:   contracts.EgressMessageTypeV2,
		TaskID:        task.TaskID,
		EnvelopeID:    task.Envelope.ID,
		TraceID:       task.TraceID,
		EventID:       eventID,
		EventKind:     eventKind,
		EmittedAt:     contracts.NewTimestamp(testutil.MustTime(t, "2026-03-06T12:00:00Z")),
		Message: contracts.OutboundMessage{
			Channel: "email",
			Target:  "alice@example.com",
			Body:    &body,
		},
		Sequence: sequence,
	}
}

func captureLog(t *testing.T, fn func()) string {
	t.Helper()
	var buffer bytes.Buffer
	previousWriter := log.Writer()
	previousFlags := log.Flags()
	log.SetOutput(&buffer)
	log.SetFlags(0)
	defer func() {
		log.SetOutput(previousWriter)
		log.SetFlags(previousFlags)
	}()
	fn()
	return buffer.String()
}

func intPtr(value int) *int {
	return &value
}

func stringPtr(value string) *string {
	return &value
}
