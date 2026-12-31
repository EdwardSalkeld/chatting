package egress

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/EdwardSalkeld/chatting/go/handler/internal/dispatch"
)

func TestUnsentMessagesAreKeptUntilTheServiceRecovers(t *testing.T) {
	task := testTaskMessage(t)
	state := newFakeState()
	state.addTask(task)
	dispatcher := &recordingDispatcher{err: dispatch.MessageDispatchError{ReasonCode: "email_dispatch_failed", NotSent: true}}
	engine := newTestEngine(t, state, dispatcher)
	message := testEgressMessage(t, task, intPtr(0), "evt:0", "message")
	completion := testEgressMessage(t, task, intPtr(1), "evt:1", "completion")
	now := message.EmittedAt.Time
	engine.now = func() time.Time { return now }

	// The completion must wait behind the unsent reply, not close the task.
	if _, err := engine.Handle(context.Background(), message); !errors.Is(err, errUpstreamUnavailable) {
		t.Fatalf("message err = %v", err)
	}
	if _, err := engine.Handle(context.Background(), completion); !errors.Is(err, errUpstreamUnavailable) {
		t.Fatalf("completion err = %v", err)
	}

	dispatcher.err = nil
	if _, err := engine.Handle(context.Background(), message); !errors.Is(err, errUpstreamUnavailable) || len(dispatcher.messages) != 0 {
		t.Fatalf("channel tried again during the pause: %v", err)
	}
	now = now.Add(unsentRetryPause)
	result, err := engine.Handle(context.Background(), message)
	if err != nil || result.Status != StatusCompleted || len(dispatcher.messages) != 1 {
		t.Fatalf("result = %#v, err = %v, sent = %d", result, err, len(dispatcher.messages))
	}
}

func TestUnsentMessagesAreDroppedLoudlyAfterTheRetryWindow(t *testing.T) {
	task := testTaskMessage(t)
	state := newFakeState()
	state.addTask(task)
	engine := newTestEngine(t, state, &recordingDispatcher{err: dispatch.MessageDispatchError{ReasonCode: "email_dispatch_failed", NotSent: true}})
	message := testEgressMessage(t, task, nil, "evt:late", "incremental")
	engine.now = func() time.Time { return message.EmittedAt.Add(unsentRetryWindow) }
	result, err := engine.Handle(context.Background(), message)
	if err != nil || result.Status != StatusDropped {
		t.Fatalf("result = %#v, err = %v", result, err)
	}
}
