package egress

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/EdwardSalkeld/chatting/go/handler/internal/contracts"
)

func submitEgress(t *testing.T, engine *Engine, method string, body []byte) *httptest.ResponseRecorder {
	t.Helper()
	mux := http.NewServeMux()
	RegisterHTTPRoutes(mux, engine, nil)
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	request := httptest.NewRequest(method, EgressRoutePath, reader)
	recorder := httptest.NewRecorder()
	mux.ServeHTTP(recorder, request)
	return recorder
}

func decodeSubmit(t *testing.T, recorder *httptest.ResponseRecorder) submitResponse {
	t.Helper()
	var response submitResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode response %q: %v", recorder.Body.String(), err)
	}
	return response
}

func TestSubmitEndpointDeliversAndReturnsOK(t *testing.T) {
	task := testTaskMessage(t)
	state := newFakeState()
	state.addTask(task)
	dispatcher := &recordingDispatcher{result: &contracts.OutboundMessage{
		Channel:  "telegram",
		Target:   task.Envelope.ReplyChannel.Target,
		Body:     stringPtr("sent"),
		Metadata: map[string]any{"message_id": int64(901)},
	}}
	engine := newTestEngine(t, state, dispatcher)

	raw, err := json.Marshal(testEgressMessage(t, task, nil, "evt:http:1", "incremental"))
	if err != nil {
		t.Fatal(err)
	}
	recorder := submitEgress(t, engine, http.MethodPost, raw)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	if response := decodeSubmit(t, recorder); response.Status != StatusDispatched || response.Metadata["message_id"] != float64(901) {
		t.Fatalf("response = %#v", response)
	}
	if len(dispatcher.messages) != 1 {
		t.Fatalf("dispatched messages = %#v", dispatcher.messages)
	}
}

func TestSubmitEndpointRejectsOversizedBody(t *testing.T) {
	engine := newTestEngine(t, newFakeState(), nil)
	recorder := submitEgress(t, engine, http.MethodPost, bytes.Repeat([]byte("x"), maxEgressBodyBytes+1))
	response := decodeSubmit(t, recorder)
	if recorder.Code != http.StatusRequestEntityTooLarge || response.Reason != "egress_payload_too_large" {
		t.Fatalf("status = %d response = %#v", recorder.Code, response)
	}
}

func TestSubmitEndpointReturns422OnDrop(t *testing.T) {
	// No task registered, so the engine drops the message as unknown_task.
	state := newFakeState()
	engine := newTestEngine(t, state, nil)
	raw, err := json.Marshal(testEgressMessage(t, testTaskMessage(t), nil, "evt:http:2", "incremental"))
	if err != nil {
		t.Fatal(err)
	}

	var recorder *httptest.ResponseRecorder
	logs := captureLog(t, func() {
		recorder = submitEgress(t, engine, http.MethodPost, raw)
	})

	if recorder.Code != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	response := decodeSubmit(t, recorder)
	if response.Status != StatusDropped || response.Reason != "unknown_task" {
		t.Fatalf("response = %#v", response)
	}
	// A drop must stay loud, same as the BBMB path.
	if !bytes.Contains([]byte(logs), []byte("egress_message_dropped")) {
		t.Fatalf("expected a loud drop log, got %q", logs)
	}
}

func TestSubmitEndpointDropsInvalidJSON(t *testing.T) {
	engine := newTestEngine(t, newFakeState(), nil)

	var recorder *httptest.ResponseRecorder
	captureLog(t, func() {
		recorder = submitEgress(t, engine, http.MethodPost, []byte("{not json"))
	})

	if recorder.Code != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d", recorder.Code)
	}
	if response := decodeSubmit(t, recorder); response.Reason != "invalid_payload" {
		t.Fatalf("response = %#v", response)
	}
}

// hangUpDispatcher sends successfully just as the caller disconnects.
type hangUpDispatcher struct {
	hangUp context.CancelFunc
	sends  int
	ctxErr error
}

func (dispatcher *hangUpDispatcher) Dispatch(ctx context.Context, message contracts.OutboundMessage, _ contracts.TaskEnvelope) (*contracts.OutboundMessage, error) {
	dispatcher.sends++
	dispatcher.hangUp()
	dispatcher.ctxErr = ctx.Err()
	return &message, nil
}

func TestCallerHangingUpDoesNotCancelTheSend(t *testing.T) {
	task := testTaskMessage(t)
	state := newFakeState()
	state.addTask(task)
	ctx, cancel := context.WithCancel(t.Context())
	dispatcher := &hangUpDispatcher{hangUp: cancel}
	engine, err := New(state, dispatcher, Config{AllowedChannels: []string{"email"}})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(testEgressMessage(t, task, nil, "evt:http:hangup", "incremental"))
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	RegisterHTTPRoutes(mux, engine, nil)
	request := httptest.NewRequestWithContext(ctx, http.MethodPost, EgressRoutePath, bytes.NewReader(raw))
	mux.ServeHTTP(httptest.NewRecorder(), request)
	if dispatcher.ctxErr != nil {
		t.Fatalf("send was cancelled: %v", dispatcher.ctxErr)
	}
	if response := decodeSubmit(t, submitEgress(t, engine, http.MethodPost, raw)); response.Status != StatusDeduped || dispatcher.sends != 1 {
		t.Fatalf("retry = %#v sends = %d", response, dispatcher.sends)
	}
}
