package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"syscall"
	"testing"
	"time"

	handlerconfig "github.com/EdwardSalkeld/chatting/go/handler/internal/config"
	"github.com/EdwardSalkeld/chatting/go/handler/internal/connectors/heartbeat"
	"github.com/EdwardSalkeld/chatting/go/handler/internal/contracts"
	"github.com/EdwardSalkeld/chatting/go/handler/internal/metrics"
	"github.com/EdwardSalkeld/chatting/go/handler/internal/testutil"
)

func TestRunPublishesInternalHeartbeatTask(t *testing.T) {
	broker := &fakeBroker{}
	state := newFakeIngressState()
	config := handlerconfig.Defaults()
	config.MaxLoops = 1
	connector := heartbeat.New(func() time.Time {
		return testutil.MustTime(t, "2026-03-09T12:00:00Z")
	})
	runner, err := NewRunner(config, broker, state, []Connector{connector}, nil)
	if err != nil {
		t.Fatal(err)
	}
	runner.now = func() time.Time {
		return testutil.MustTime(t, "2026-03-09T12:00:01Z")
	}

	if err := runner.Run(context.Background()); err != nil {
		t.Fatal(err)
	}

	if len(broker.published) != 1 {
		t.Fatalf("published = %#v", broker.published)
	}
	published := broker.published[0]
	if published.queue != HeartbeatQueueName {
		t.Fatalf("publish queue = %q", published.queue)
	}
	raw, err := json.Marshal(published.payload)
	if err != nil {
		t.Fatal(err)
	}
	taskMessage, err := contracts.DecodeTaskQueueMessage(raw)
	if err != nil {
		t.Fatal(err)
	}
	if taskMessage.Envelope.Source != "internal" {
		t.Fatalf("source = %q", taskMessage.Envelope.Source)
	}
	if taskMessage.Envelope.ReplyChannel.Type != "internal" || taskMessage.Envelope.ReplyChannel.Target != "heartbeat" {
		t.Fatalf("reply channel = %#v", taskMessage.Envelope.ReplyChannel)
	}
	if _, ok := state.tasks[taskMessage.TaskID]; !ok {
		t.Fatalf("task was not recorded: %#v", state.tasks)
	}
	if !state.seen[taskMessage.Envelope.Source][taskMessage.Envelope.DedupeKey] {
		t.Fatalf("dedupe key was not marked seen: %#v", state.seen)
	}
}

func TestPublishIngressAcksAckingConnectorAfterPublish(t *testing.T) {
	broker := &fakeBroker{}
	state := newFakeIngressState()
	envelope := heartbeat.BuildEnvelope(1, testutil.MustTime(t, "2026-03-09T12:00:00Z"))
	connector := &fakeAckingConnector{envelopes: []contracts.TaskEnvelope{envelope}}
	runner, err := NewRunner(handlerconfig.Defaults(), broker, state, []Connector{connector}, nil)
	if err != nil {
		t.Fatal(err)
	}

	published, err := runner.PublishIngress(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	if published != 1 {
		t.Fatalf("published = %d", published)
	}
	if got, want := connector.acked, []string{envelope.ID}; !reflect.DeepEqual(got, want) {
		t.Fatalf("acked = %#v, want %#v", got, want)
	}
}

func TestPublishIngressLeavesAnUnownedEventPendingAndCarriesOn(t *testing.T) {
	broker := &fakeBroker{}
	state := newFakeIngressState()
	unowned := heartbeat.BuildEnvelope(1, testutil.MustTime(t, "2026-03-09T12:00:00Z"))
	owned := heartbeat.BuildEnvelope(2, testutil.MustTime(t, "2026-03-09T12:00:00Z"))
	state.unownedIDs = map[string]bool{unowned.ID: true}
	connector := &fakeAckingConnector{envelopes: []contracts.TaskEnvelope{unowned, owned}}
	runner, err := NewRunner(handlerconfig.Defaults(), broker, state, []Connector{connector}, nil)
	if err != nil {
		t.Fatal(err)
	}

	published, err := runner.PublishIngress(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	if published != 1 {
		t.Fatalf("published = %d", published)
	}
	if got, want := connector.acked, []string{owned.ID}; !reflect.DeepEqual(got, want) {
		t.Fatalf("acked = %#v, want %#v", got, want)
	}
}

func TestPublishIngressAcksSeenEnvelopeFromAckingConnector(t *testing.T) {
	broker := &fakeBroker{}
	state := newFakeIngressState()
	envelope := heartbeat.BuildEnvelope(1, testutil.MustTime(t, "2026-03-09T12:00:00Z"))
	state.seen[envelope.Source] = map[string]bool{envelope.DedupeKey: true}
	connector := &fakeAckingConnector{envelopes: []contracts.TaskEnvelope{envelope}}
	runner, err := NewRunner(handlerconfig.Defaults(), broker, state, []Connector{connector}, nil)
	if err != nil {
		t.Fatal(err)
	}

	published, err := runner.PublishIngress(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	if published != 0 {
		t.Fatalf("published = %d", published)
	}
	if len(broker.published) != 0 {
		t.Fatalf("broker published = %#v", broker.published)
	}
	if got, want := connector.acked, []string{envelope.ID}; !reflect.DeepEqual(got, want) {
		t.Fatalf("acked = %#v, want %#v", got, want)
	}
}

type flakyPollConnector struct{ calls int }

type flakyPublishBroker struct {
	fakeBroker
	calls int
}

func (broker *flakyPublishBroker) PublishJSON(ctx context.Context, queueName string, payload map[string]any) (string, error) {
	broker.calls++
	if broker.calls == 1 {
		return "", errors.New("broker unavailable")
	}
	return broker.fakeBroker.PublishJSON(ctx, queueName, payload)
}

func (connector *flakyPollConnector) Poll(context.Context) ([]contracts.TaskEnvelope, error) {
	connector.calls++
	if connector.calls == 1 {
		return nil, errors.New("mailbox unavailable")
	}
	return nil, nil
}

func TestRunRetriesFailedPollWithoutBlockingOtherConnectors(t *testing.T) {
	broker := &fakeBroker{}
	flaky := &flakyPollConnector{}
	config := handlerconfig.Defaults()
	config.MaxLoops = 2
	heartbeatConnector := heartbeat.New(func() time.Time { return testutil.MustTime(t, "2026-03-09T12:00:00Z") })
	runner, err := NewRunner(config, broker, newFakeIngressState(), []Connector{flaky, heartbeatConnector}, nil)
	if err != nil {
		t.Fatal(err)
	}
	runner.sleep = func(context.Context, time.Duration) error { return nil }
	if err := runner.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if flaky.calls != 2 || len(broker.published) == 0 {
		t.Fatalf("polls=%d published=%d", flaky.calls, len(broker.published))
	}
}

func TestRunRetriesFailedPublishWithoutAcknowledgingEarly(t *testing.T) {
	broker := &flakyPublishBroker{}
	envelope := heartbeat.BuildEnvelope(1, testutil.MustTime(t, "2026-03-09T12:00:00Z"))
	connector := &fakeAckingConnector{envelopes: []contracts.TaskEnvelope{envelope}}
	config := handlerconfig.Defaults()
	config.MaxLoops = 2
	runner, err := NewRunner(config, broker, newFakeIngressState(), []Connector{connector}, nil)
	if err != nil {
		t.Fatal(err)
	}
	runner.sleep = func(context.Context, time.Duration) error {
		if len(connector.acked) != 0 {
			t.Fatal("acknowledged before publish succeeded")
		}
		return nil
	}
	if err := runner.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if broker.calls != 2 || len(connector.acked) != 1 {
		t.Fatalf("calls=%d acked=%v", broker.calls, connector.acked)
	}
}

func TestRunReturnsWhenContextIsCancelledDuringConnectorPoll(t *testing.T) {
	broker := &fakeBroker{}
	config := handlerconfig.Defaults()
	config.MaxLoops = 0
	ctx, cancel := context.WithCancel(context.Background())
	connector := &fakeCancelingConnector{onPoll: cancel}
	runner, err := NewRunner(config, broker, newFakeIngressState(), []Connector{connector}, nil)
	if err != nil {
		t.Fatal(err)
	}

	if err := runner.Run(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestRunEnsuresQueueAndRecordsLoopMetrics(t *testing.T) {
	broker := &fakeBroker{}
	recorder := metrics.New(testutil.MustTime(t, "2026-03-09T12:00:00Z"), nil)
	config := handlerconfig.Defaults()
	config.MaxLoops = 1
	config.PollIntervalSeconds = 100
	runner, err := NewRunner(config, broker, nil, nil, recorder)
	if err != nil {
		t.Fatal(err)
	}
	runner.now = func() time.Time {
		return testutil.MustTime(t, "2026-03-09T12:00:02Z")
	}

	if err := runner.Run(context.Background()); err != nil {
		t.Fatal(err)
	}

	if got, want := broker.ensured, []string{HeartbeatQueueName}; !reflect.DeepEqual(got, want) {
		t.Fatalf("ensured = %#v, want %#v", got, want)
	}
	snapshot := recorder.Snapshot()
	if snapshot["loops_total"] != 1 {
		t.Fatalf("loops_total = %v", snapshot["loops_total"])
	}
	if snapshot["last_loop_completed_timestamp_seconds"] != float64(testutil.MustTime(t, "2026-03-09T12:00:02Z").Unix()) {
		t.Fatalf("last_loop_completed_timestamp_seconds = %v", snapshot["last_loop_completed_timestamp_seconds"])
	}
}

type publishCall struct {
	queue   string
	payload map[string]any
}

type startupBroker struct {
	fakeBroker
	errors []error
	calls  int
}

func (b *startupBroker) EnsureQueue(ctx context.Context, name string) error {
	b.calls++
	if len(b.errors) > 0 {
		err := b.errors[0]
		b.errors = b.errors[1:]
		return err
	}
	return nil
}

func TestStartupBrokerReadiness(t *testing.T) {
	for _, tc := range []struct {
		name      string
		failures  []error
		wantCalls int
		wantErr   error
	}{
		{"eventually ready", []error{fmt.Errorf("dial: %w", syscall.ECONNREFUSED), syscall.ECONNREFUSED}, 3, nil},
		{"permanent error", []error{syscall.EACCES}, 1, syscall.EACCES},
		{"bounded", []error{syscall.ECONNREFUSED, syscall.ECONNREFUSED, syscall.ECONNREFUSED, syscall.ECONNREFUSED, syscall.ECONNREFUSED, syscall.ECONNREFUSED, syscall.ECONNREFUSED, syscall.ECONNREFUSED, syscall.ECONNREFUSED, syscall.ECONNREFUSED}, 10, syscall.ECONNREFUSED},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := &startupBroker{errors: tc.failures}
			cfg := handlerconfig.Defaults()
			cfg.MaxLoops = 1
			r, err := NewRunner(cfg, b, nil, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			r.sleep = func(context.Context, time.Duration) error { return nil }
			err = r.Run(context.Background())
			if !errors.Is(err, tc.wantErr) || b.calls != tc.wantCalls {
				t.Fatalf("err=%v calls=%d", err, b.calls)
			}
		})
	}
}

func TestStartupRetryStopsOnCancellation(t *testing.T) {
	b := &startupBroker{errors: []error{syscall.ECONNREFUSED}}
	r, err := NewRunner(handlerconfig.Defaults(), b, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	r.sleep = func(context.Context, time.Duration) error { cancel(); return context.Canceled }
	if err = r.Run(ctx); err != nil || b.calls != 1 {
		t.Fatalf("err=%v calls=%d", err, b.calls)
	}
}

type fakeBroker struct {
	ensured   []string
	published []publishCall
	files     []string
}

func (broker *fakeBroker) EnsureQueue(ctx context.Context, queueName string) error {
	broker.ensured = append(broker.ensured, queueName)
	return nil
}

func (broker *fakeBroker) PublishJSON(ctx context.Context, queueName string, payload map[string]any) (string, error) {
	broker.published = append(broker.published, publishCall{queue: queueName, payload: payload})
	return "guid-published", nil
}

func (broker *fakeBroker) PutFile(ctx context.Context, data []byte) (string, error) {
	broker.files = append(broker.files, string(data))
	return "bbmb://" + string(data), nil
}

type fakeIngressState struct {
	seen       map[string]map[string]bool
	tasks      map[string]contracts.TaskQueueMessage
	unownedIDs map[string]bool
}

func newFakeIngressState() *fakeIngressState {
	return &fakeIngressState{
		seen:  map[string]map[string]bool{},
		tasks: map[string]contracts.TaskQueueMessage{},
	}
}

func (state *fakeIngressState) Seen(ctx context.Context, source string, dedupeKey string) (bool, error) {
	return state.seen[source][dedupeKey], nil
}

func (state *fakeIngressState) MarkSeen(ctx context.Context, source string, dedupeKey string) error {
	if state.seen[source] == nil {
		state.seen[source] = map[string]bool{}
	}
	state.seen[source][dedupeKey] = true
	return nil
}

func (state *fakeIngressState) RecordTask(ctx context.Context, taskMessage contracts.TaskQueueMessage) error {
	state.tasks[taskMessage.TaskID] = taskMessage
	return nil
}

func (state *fakeIngressState) AssignTask(ctx context.Context, taskMessage contracts.TaskQueueMessage) (contracts.TaskQueueMessage, error) {
	if state.unownedIDs[taskMessage.Envelope.ID] {
		return taskMessage, contracts.ErrGitHubNeedsContext
	}
	taskMessage.WorkItemID = "item_assigned"
	return taskMessage, nil
}

type fakeAckingConnector struct {
	envelopes []contracts.TaskEnvelope
	acked     []string
}

func (connector *fakeAckingConnector) Poll(ctx context.Context) ([]contracts.TaskEnvelope, error) {
	return connector.envelopes, nil
}

func (connector *fakeAckingConnector) AckEnvelope(ctx context.Context, envelopeID string) error {
	connector.acked = append(connector.acked, envelopeID)
	return nil
}

type fakeCancelingConnector struct {
	onPoll func()
}

func (connector *fakeCancelingConnector) Poll(ctx context.Context) ([]contracts.TaskEnvelope, error) {
	if connector.onPoll != nil {
		connector.onPoll()
	}
	return nil, context.Canceled
}

type lostReplyBroker struct{ fakeBroker }

func (broker *lostReplyBroker) PublishJSON(ctx context.Context, queue string, payload map[string]any) (string, error) {
	guid, err := broker.fakeBroker.PublishJSON(ctx, queue, payload)
	if len(broker.published) == 1 {
		return "", context.DeadlineExceeded
	}
	return guid, err
}

func TestLostPublishReplyKeepsCheckpointAndReusesIdentity(t *testing.T) {
	broker := &lostReplyBroker{}
	state := newFakeIngressState()
	envelope := heartbeat.BuildEnvelope(1, time.Now())
	connector := &fakeAckingConnector{envelopes: []contracts.TaskEnvelope{envelope}}
	runner, err := NewRunner(handlerconfig.Defaults(), broker, state, []Connector{connector}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := runner.PublishIngress(ctx); err == nil || len(connector.acked) != 0 || state.seen[envelope.Source][envelope.DedupeKey] {
		t.Fatal("uncertain publish advanced source")
	}
	if _, err := runner.PublishIngress(ctx); err != nil {
		t.Fatal(err)
	}
	if len(connector.acked) != 1 || len(broker.published) != 2 || len(state.tasks) != 1 {
		t.Fatal("expected one identity across two publishes")
	}
	for _, p := range broker.published {
		if p.payload["task_id"] != "task:"+envelope.ID {
			t.Fatal("unstable identity")
		}
	}
}

func TestPublishRoutesByAssignedWorkItem(t *testing.T) {
	broker := &fakeBroker{}
	envelope := heartbeat.BuildEnvelope(1, time.Now())
	envelope.Source = "im"
	envelope.ReplyChannel = contracts.ReplyChannel{Type: "telegram", Target: "123"}
	connector := &fakeAckingConnector{envelopes: []contracts.TaskEnvelope{envelope}}
	runner, err := NewRunner(handlerconfig.Defaults(), broker, newFakeIngressState(), []Connector{connector}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := runner.PublishIngress(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(broker.published) != 1 || broker.published[0].queue != "chatting.tasks.v2.item_assigned" {
		t.Fatalf("unexpected work queue: %#v", broker.published)
	}
}

func TestAttachmentsAreStoredOncePerAcceptedEvent(t *testing.T) {
	broker := &fakeBroker{}
	state := newFakeIngressState()
	envelope := heartbeat.BuildEnvelope(1, time.Now())
	envelope.Source = "im"
	envelope.ReplyChannel = contracts.ReplyChannel{Type: "telegram", Target: "1"}
	name := "report.pdf"
	envelope.Attachments = []contracts.AttachmentRef{{Name: &name, Data: []byte("pdf")}, {URI: "file:///already/stored"}}
	runner, err := NewRunner(handlerconfig.Defaults(), broker, state, []Connector{&fakeAckingConnector{envelopes: []contracts.TaskEnvelope{envelope}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	// The second poll returns the same event, as a mailbox does until its ack.
	for range 2 {
		if _, err := runner.PublishIngress(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if !reflect.DeepEqual(broker.files, []string{"pdf"}) || len(broker.published) != 1 {
		t.Fatalf("files = %q, published = %d", broker.files, len(broker.published))
	}
	raw, err := json.Marshal(broker.published[0].payload)
	if err != nil {
		t.Fatal(err)
	}
	task, err := contracts.DecodeTaskQueueMessage(raw)
	if err != nil {
		t.Fatal(err)
	}
	want := []contracts.AttachmentRef{{URI: "bbmb://pdf", Name: &name}, {URI: "file:///already/stored"}}
	if !reflect.DeepEqual(task.Envelope.Attachments, want) {
		t.Fatalf("attachments = %#v", task.Envelope.Attachments)
	}
}
