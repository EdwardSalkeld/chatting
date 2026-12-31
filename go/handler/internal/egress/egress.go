package egress

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	"github.com/EdwardSalkeld/chatting/go/handler/internal/connectors/heartbeat"
	"github.com/EdwardSalkeld/chatting/go/handler/internal/contracts"
	"github.com/EdwardSalkeld/chatting/go/handler/internal/dispatch"
	sqlitestate "github.com/EdwardSalkeld/chatting/go/handler/internal/state/sqlite"
)

type TaskRecord = sqlitestate.TaskLedgerRecord

type StagedRecord = sqlitestate.StagedEgressRecord

type State interface {
	GetTask(ctx context.Context, taskID string) (*TaskRecord, error)
	IsTaskCompleted(ctx context.Context, taskID string, envelopeID string) (bool, error)
	CompleteStagedEvent(ctx context.Context, taskID, envelopeID, traceID, eventID string) error
	HasDispatchedEventID(ctx context.Context, taskID string, eventID string) (bool, error)
	MarkDispatchedEventID(ctx context.Context, taskID string, eventID string) error
	StageEgressEvent(ctx context.Context, message contracts.EgressQueueMessage) error
	ExpectedSequence(ctx context.Context, taskID string) (int, error)
	GetStagedEventBySequence(ctx context.Context, taskID string, sequence int) (*StagedRecord, error)
	MarkStagedEventDispatched(ctx context.Context, taskID string, eventID string, sequence int) error
}

type Dispatcher interface {
	Dispatch(ctx context.Context, message contracts.OutboundMessage, envelope contracts.TaskEnvelope) (*contracts.OutboundMessage, error)
}

type Engine struct {
	// mu serializes handling so concurrent HTTP submits cannot race on the
	// state store.
	mu              sync.Mutex
	state           State
	dispatcher      Dispatcher
	allowedChannels map[string]bool
	onCompletion    func(context.Context, contracts.EgressQueueMessage) error
	onDrop          func(context.Context, contracts.EgressQueueMessage, string)
	now             func() time.Time
	// retryAt holds when a channel that just failed temporarily may be tried
	// again, so an outage costs one slow attempt rather than one per message.
	retryAt map[string]time.Time
}

const (
	// unsentRetryWindow is how long an unsent message stays worth retrying,
	// measured from when the worker emitted it. After that it is dropped loudly.
	unsentRetryWindow = time.Hour
	unsentRetryPause  = 15 * time.Second
)

// errUpstreamUnavailable tells the caller to submit the same event again later.
var errUpstreamUnavailable = errors.New("upstream_unavailable")

type Config struct {
	AllowedChannels []string
	// OnCompletion runs once a task's completion event has been applied.
	OnCompletion func(context.Context, contracts.EgressQueueMessage) error
	// OnDrop is invoked whenever the engine drops an egress message for an
	// error-class reason (bad payload, unknown task, disallowed channel, dispatch
	// failure). Dropping is treated as an operational error, so the engine always
	// logs a loud line; the hook is responsible for the operator alert (email). It
	// is NOT called for idempotency drops (a late/duplicate event after task
	// completion).
	OnDrop func(context.Context, contracts.EgressQueueMessage, string)
}

func New(state State, dispatcher Dispatcher, config Config) (*Engine, error) {
	if state == nil {
		return nil, errors.New("state is required")
	}
	if dispatcher == nil {
		return nil, errors.New("dispatcher is required")
	}
	allowedChannels := make(map[string]bool, len(config.AllowedChannels))
	for _, channel := range config.AllowedChannels {
		allowedChannels[channel] = true
	}
	return &Engine{
		state:           state,
		dispatcher:      dispatcher,
		allowedChannels: allowedChannels,
		onCompletion:    config.OnCompletion,
		onDrop:          config.OnDrop,
		now:             time.Now,
		retryAt:         map[string]time.Time{},
	}, nil
}

type Result struct {
	Status   string
	Reason   string
	Metadata map[string]any
}

const (
	StatusDispatched = "dispatched"
	StatusStaged     = "staged"
	StatusCompleted  = "completed"
	StatusDropped    = "dropped"
	StatusDeduped    = "deduped"
)

// HandleRaw decodes a raw egress payload and dispatches it. Safe for concurrent
// callers: handling is serialized.
func (engine *Engine) HandleRaw(ctx context.Context, raw []byte) (Result, error) {
	engine.mu.Lock()
	defer engine.mu.Unlock()
	message, err := contracts.DecodeEgressQueueMessage(raw)
	if err != nil {
		return engine.dropInvalidPayload(ctx, message)
	}
	return engine.handleLocked(ctx, message)
}

// Handle validates and dispatches a decoded egress message, serialized against
// other callers.
func (engine *Engine) Handle(ctx context.Context, message contracts.EgressQueueMessage) (Result, error) {
	engine.mu.Lock()
	defer engine.mu.Unlock()
	return engine.handleLocked(ctx, message)
}

func (engine *Engine) handleLocked(ctx context.Context, message contracts.EgressQueueMessage) (Result, error) {
	if err := message.Validate(); err != nil {
		return engine.dropInvalidPayload(ctx, message)
	}

	completed, err := engine.state.IsTaskCompleted(ctx, message.TaskID, message.EnvelopeID)
	if err != nil {
		return Result{}, err
	}
	if completed {
		// Idempotency, not an error: a late or duplicate event after the task already
		// completed. Log plainly and do not raise the operator alert.
		log.Printf("egress_dropped_after_completion task_id=%s event_id=%s", message.TaskID, message.EventID)
		return Result{Status: StatusDropped, Reason: "completed_task"}, nil
	}

	task, err := engine.state.GetTask(ctx, message.TaskID)
	if err != nil {
		return Result{}, err
	}
	if task == nil || task.EnvelopeID != message.EnvelopeID {
		return engine.surfaceDrop(ctx, message, "unknown_task")
	}

	if !engine.channelAllowed(message, task) {
		result, err := engine.surfaceDrop(ctx, message, "disallowed_channel")
		if err != nil || message.Sequence == nil {
			return result, err
		}
		if err := engine.skipSequencedEvent(ctx, message); err != nil {
			return Result{}, err
		}
		return result, nil
	}

	dispatched, err := engine.state.HasDispatchedEventID(ctx, message.TaskID, message.EventID)
	if err != nil {
		return Result{}, err
	}
	if dispatched {
		return Result{Status: StatusDeduped}, nil
	}

	if message.Sequence == nil {
		if message.EventKind == "completion" {
			return engine.surfaceDrop(ctx, message, "invalid_payload")
		}
		dispatchedMessage, err := engine.dispatchAndMark(ctx, task, message)
		if errors.Is(err, dispatch.ErrChannelNotConfigured) {
			return engine.surfaceDrop(ctx, message, dispatch.ReasonChannelNotConfigured)
		}
		if err != nil {
			if reason, ok := dispatchFailureReason(err); ok {
				return engine.dropFailedDispatch(ctx, message, reason)
			}
			return Result{}, err
		}
		return Result{Status: StatusDispatched, Metadata: outboundMetadata(dispatchedMessage)}, nil
	}

	if err := engine.state.StageEgressEvent(ctx, message); err != nil {
		return Result{}, err
	}
	result, err := engine.Flush(ctx, message.TaskID)
	if err != nil {
		return Result{}, err
	}
	if result.Status == "" {
		return Result{Status: StatusStaged}, nil
	}
	return result, nil
}

// Only consume an invalid event's sequence when its routing identity can be
// established. A malformed or unknown task must never advance another task.
func (engine *Engine) dropInvalidPayload(ctx context.Context, message contracts.EgressQueueMessage) (Result, error) {
	result, err := engine.surfaceDrop(ctx, message, "invalid_payload")
	if err != nil || message.SchemaVersion != contracts.SchemaVersion || message.MessageType != contracts.EgressMessageTypeV2 ||
		strings.TrimSpace(message.TaskID) == "" || strings.TrimSpace(message.EnvelopeID) == "" ||
		strings.TrimSpace(message.EventID) == "" || message.Sequence == nil || *message.Sequence < 0 {
		return result, err
	}
	completed, err := engine.state.IsTaskCompleted(ctx, message.TaskID, message.EnvelopeID)
	if err != nil {
		return Result{}, err
	}
	if completed {
		result.Metadata = map[string]any{"sequence_consumed": true}
		return result, nil
	}
	task, err := engine.state.GetTask(ctx, message.TaskID)
	if err != nil {
		return Result{}, err
	}
	if task == nil || task.EnvelopeID != message.EnvelopeID {
		return result, nil
	}
	tombstoneID := sha256.Sum256([]byte(fmt.Sprintf("%q:%q:%d:%q", message.TaskID, message.EnvelopeID, *message.Sequence, message.EventID)))
	tombstoneEventID := fmt.Sprintf("invalid-egress-tombstone:%x", tombstoneID)
	staged, err := engine.state.GetStagedEventBySequence(ctx, message.TaskID, *message.Sequence)
	if err != nil {
		return Result{}, err
	}
	if staged != nil {
		// Never replace or mark an already-staged event as dispatched.
		if staged.EventID == tombstoneEventID {
			result.Metadata = map[string]any{"sequence_consumed": true}
		}
		return result, nil
	}
	// Store a valid, non-dispatchable tombstone: skipSequencedEvent records its
	// ID as dispatched before staging it, so Flush only advances the cursor.
	body := "Dropped invalid event"
	message.EventID = tombstoneEventID
	message.TraceID = "invalid-egress"
	message.EventKind = "message"
	message.EmittedAt = contracts.NewTimestamp(time.Now())
	message.Message = contracts.OutboundMessage{Channel: "log", Target: "invalid-egress", Body: &body}
	if err := engine.skipSequencedEvent(ctx, message); err != nil {
		return Result{}, err
	}
	result.Metadata = map[string]any{"sequence_consumed": true}
	return result, nil
}

func (engine *Engine) Flush(ctx context.Context, taskID string) (Result, error) {
	task, err := engine.state.GetTask(ctx, taskID)
	if err != nil {
		return Result{}, err
	}
	if task == nil {
		return Result{}, nil
	}

	var last Result
	for {
		expected, err := engine.state.ExpectedSequence(ctx, taskID)
		if err != nil {
			return Result{}, err
		}
		staged, err := engine.state.GetStagedEventBySequence(ctx, taskID, expected)
		if err != nil {
			return Result{}, err
		}
		if staged == nil {
			return last, nil
		}

		dispatched, err := engine.state.HasDispatchedEventID(ctx, taskID, staged.EventID)
		if err != nil {
			return Result{}, err
		}
		if dispatched {
			if err := engine.state.MarkStagedEventDispatched(ctx, taskID, staged.EventID, staged.Sequence); err != nil {
				return Result{}, err
			}
			last = Result{Status: StatusDeduped}
			continue
		}

		message := staged.EgressMessage
		if message.EventKind == "completion" {
			// Completion atomically records the completed task and removes all
			// staged events and sequence state. Advancing or deduping first can
			// strand an open task if a later write fails.
			if err := engine.state.CompleteStagedEvent(ctx, message.TaskID, message.EnvelopeID, message.TraceID, message.EventID); err != nil {
				return Result{}, err
			}
			if engine.onCompletion != nil {
				if err := engine.onCompletion(ctx, message); err != nil {
					return Result{}, err
				}
			}
			return Result{Status: StatusCompleted}, nil
		}

		if !engine.channelAllowed(message, task) {
			// A disallowed channel is a loud drop, not a fatal error: surface it and
			// advance past the staged event so the flush is not stuck crash-looping.
			result, err := engine.surfaceDrop(ctx, message, "disallowed_channel")
			if err != nil {
				return Result{}, err
			}
			if err := engine.state.MarkStagedEventDispatched(ctx, taskID, staged.EventID, staged.Sequence); err != nil {
				return Result{}, err
			}
			last = result
			continue
		}
		dispatchedMessage, err := engine.dispatchAndMark(ctx, task, message)
		if errors.Is(err, dispatch.ErrChannelNotConfigured) {
			result, err := engine.surfaceDrop(ctx, message, dispatch.ReasonChannelNotConfigured)
			if err != nil {
				return Result{}, err
			}
			if err := engine.state.MarkStagedEventDispatched(ctx, taskID, staged.EventID, staged.Sequence); err != nil {
				return Result{}, err
			}
			last = result
			continue
		}
		if err != nil {
			reason, ok := dispatchFailureReason(err)
			if !ok {
				return Result{}, err
			}
			drop, err := engine.dropFailedDispatch(ctx, message, reason)
			if err != nil {
				return Result{}, err
			}
			if err := engine.state.MarkStagedEventDispatched(ctx, taskID, staged.EventID, staged.Sequence); err != nil {
				return Result{}, err
			}
			last = drop
			continue
		}
		if err := engine.state.MarkStagedEventDispatched(ctx, taskID, staged.EventID, staged.Sequence); err != nil {
			return Result{}, err
		}
		last = Result{Status: StatusDispatched, Metadata: outboundMetadata(dispatchedMessage)}
	}
}

// surfaceDrop makes an error-class drop loud: it emits a structured ERROR log line
// (with a short body preview when present) and invokes the drop hook so the operator is
// alerted. Every error-class drop must go through here so the engine logs uniformly for
// all of them. It always reports the event as dropped and never returns an error.
func (engine *Engine) surfaceDrop(ctx context.Context, message contracts.EgressQueueMessage, reason string) (Result, error) {
	log.Printf("egress_message_dropped task_id=%s event_id=%s channel=%s target=%s event_kind=%s reason=%s%s",
		message.TaskID, message.EventID, message.Message.Channel, message.Message.Target, message.EventKind, reason, egressBodyPreview(message))
	if engine.onDrop != nil {
		engine.onDrop(ctx, message, reason)
	}
	return Result{Status: StatusDropped, Reason: reason}, nil
}

// egressBodyPreview returns a truncated, single-line preview of the message body for
// logging, or "" when there is no body. It never appears without a leading space.
func egressBodyPreview(message contracts.EgressQueueMessage) string {
	if message.Message.Body == nil {
		return ""
	}
	body := strings.TrimSpace(*message.Message.Body)
	if body == "" {
		return ""
	}
	body = strings.Join(strings.Fields(body), " ")
	const maxLen = 120
	if runes := []rune(body); len(runes) > maxLen {
		body = string(runes[:maxLen]) + "..."
	}
	return fmt.Sprintf(" body=%q", body)
}

// skipSequencedEvent consumes the sequence slot of an event dropped before staging, so
// later events for the task (including its completion) are not left waiting on it. The
// event is recorded as dispatched and staged, and the flush then steps over it as a
// duplicate without sending it or alerting a second time.
func (engine *Engine) skipSequencedEvent(ctx context.Context, message contracts.EgressQueueMessage) error {
	if err := engine.state.MarkDispatchedEventID(ctx, message.TaskID, message.EventID); err != nil {
		return err
	}
	expected, err := engine.state.ExpectedSequence(ctx, message.TaskID)
	if err != nil {
		return err
	}
	// A retry of an already-skipped event must not re-stage it behind the cursor,
	// where nothing would ever remove it.
	if *message.Sequence >= expected {
		if err := engine.state.StageEgressEvent(ctx, message); err != nil {
			return err
		}
	}
	_, err = engine.Flush(ctx, message.TaskID)
	return err
}

// dropFailedDispatch handles a permanent per-message dispatch failure: it surfaces the
// drop (loud log + operator alert via the hook), records the event as dispatched so it
// is not retried, and reports the event as dropped. The egress message is acked by the
// caller, so a single bad event no longer crash-loops the handler. reasonCode carries
// the upstream API description for the log/alert. The response exposes only the
// stable reason code, without potentially sensitive upstream descriptions.
func (engine *Engine) dropFailedDispatch(ctx context.Context, message contracts.EgressQueueMessage, reasonCode string) (Result, error) {
	if _, err := engine.surfaceDrop(ctx, message, reasonCode); err != nil {
		return Result{}, err
	}
	if err := engine.state.MarkDispatchedEventID(ctx, message.TaskID, message.EventID); err != nil {
		return Result{}, err
	}
	code, _, _ := strings.Cut(reasonCode, " ")
	if !strings.HasPrefix(code, "telegram_attachment_") {
		code = "dispatch_failed"
	}
	return Result{Status: StatusDropped, Reason: code}, nil
}

// dispatchFailureReason reports whether err is a per-message dispatch failure (as
// opposed to an infrastructure error that should still abort the run) and returns the
// reason code, which carries any upstream API description.
func dispatchFailureReason(err error) (string, bool) {
	var dispatchErr dispatch.MessageDispatchError
	if errors.As(err, &dispatchErr) {
		return dispatchErr.ReasonCode, true
	}
	return "", false
}

func (engine *Engine) dispatchAndMark(ctx context.Context, task *TaskRecord, message contracts.EgressQueueMessage) (*contracts.OutboundMessage, error) {
	channel := message.Message.Channel
	if channel == "final" {
		channel = task.TaskMessage.Envelope.ReplyChannel.Type
	}
	now := engine.now()
	retryable := now.Sub(message.EmittedAt.Time) < unsentRetryWindow
	if retryable && now.Before(engine.retryAt[channel]) {
		return nil, errUpstreamUnavailable
	}
	dispatched, err := engine.dispatcher.Dispatch(ctx, message.Message, task.TaskMessage.Envelope)
	if err != nil {
		var dispatchErr dispatch.MessageDispatchError
		if errors.As(err, &dispatchErr) && dispatchErr.NotSent && retryable {
			engine.retryAt[channel] = engine.now().Add(unsentRetryPause)
			log.Printf("egress_send_deferred task_id=%s event_id=%s channel=%s reason=%s",
				message.TaskID, message.EventID, channel, dispatchErr.ReasonCode)
			return nil, errUpstreamUnavailable
		}
		return nil, err
	}
	delete(engine.retryAt, channel)
	if err := engine.state.MarkDispatchedEventID(ctx, message.TaskID, message.EventID); err != nil {
		return nil, err
	}
	return dispatched, nil
}

func outboundMetadata(message *contracts.OutboundMessage) map[string]any {
	if message == nil || len(message.Metadata) == 0 {
		return nil
	}
	return message.Metadata
}

func (engine *Engine) channelAllowed(message contracts.EgressQueueMessage, task *TaskRecord) bool {
	if message.EventKind == "completion" {
		return true
	}
	if task != nil && heartbeat.IsLogPong(message.Message, task.TaskMessage.Envelope) {
		return true
	}
	if task != nil && message.Message.Channel == "final" {
		return engine.allowedChannels[task.TaskMessage.Envelope.ReplyChannel.Type]
	}
	return engine.allowedChannels[message.Message.Channel]
}
