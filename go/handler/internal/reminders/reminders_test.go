package reminders

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	sqlitestate "github.com/EdwardSalkeld/chatting/go/handler/internal/state/sqlite"
)

func newTestServer(t *testing.T) (*httptest.Server, *sqlitestate.Store) {
	t.Helper()
	store, err := sqlitestate.Open(context.Background(), filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	mux := http.NewServeMux()
	service := NewService(store)
	RegisterRoutes(mux, service)
	RegisterUIRoutes(mux, service)
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	return server, store
}

func validBody(key string, prompt string) string {
	return `{"run_at":"2026-08-15T14:30:00+01:00","prompt":"` + prompt + `","reply_channel":{"type":"telegram","target":"-123","metadata":{"message_id":42}},"context_refs":["repo:/workspace"],"prompt_context":["Be concise."],"created_from_task_id":"task:telegram:1","created_by":"worker","idempotency_key":"` + key + `"}`
}

func readBody(t *testing.T, response *http.Response) []byte {
	t.Helper()
	defer response.Body.Close()
	raw, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func decodeReminder(t *testing.T, raw []byte) reminderJSON {
	t.Helper()
	var body struct {
		Reminder reminderJSON `json:"reminder"`
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		t.Fatalf("decode: %v body=%s", err, raw)
	}
	return body.Reminder
}

func TestRemindersAPILifecycleAndIdempotency(t *testing.T) {
	server, _ := newTestServer(t)
	client := server.Client()
	createdResponse, err := client.Post(server.URL+"/api/reminders", "application/json", strings.NewReader(validBody("create-1", "Do it")))
	if err != nil {
		t.Fatal(err)
	}
	if createdResponse.StatusCode != http.StatusCreated {
		t.Fatalf("create status=%d body=%s", createdResponse.StatusCode, readBody(t, createdResponse))
	}
	created := decodeReminder(t, readBody(t, createdResponse))
	if created.Revision != 1 || created.Status != "scheduled" || created.RunAt != "2026-08-15T13:30:00Z" {
		t.Fatalf("created=%+v", created)
	}

	retryResponse, err := client.Post(server.URL+"/api/reminders", "application/json", strings.NewReader(validBody("create-1", "Do it")))
	if err != nil {
		t.Fatal(err)
	}
	if retryResponse.StatusCode != http.StatusOK {
		t.Fatalf("retry status=%d", retryResponse.StatusCode)
	}
	if retried := decodeReminder(t, readBody(t, retryResponse)); retried.ReminderID != created.ReminderID {
		t.Fatalf("retried=%+v", retried)
	}
	conflict, err := client.Post(server.URL+"/api/reminders", "application/json", strings.NewReader(validBody("create-1", "Different")))
	if err != nil {
		t.Fatal(err)
	}
	_ = readBody(t, conflict)
	if conflict.StatusCode != http.StatusConflict {
		t.Fatalf("reused key with different body status=%d", conflict.StatusCode)
	}

	listResponse, err := client.Get(server.URL + "/api/reminders?status=scheduled")
	if err != nil {
		t.Fatal(err)
	}
	var list struct {
		Reminders []reminderJSON `json:"reminders"`
	}
	if err := json.Unmarshal(readBody(t, listResponse), &list); err != nil || len(list.Reminders) != 1 {
		t.Fatalf("list=%+v err=%v", list, err)
	}

	putRequest, _ := http.NewRequest(http.MethodPut, server.URL+"/api/reminders/"+created.ReminderID, strings.NewReader(validBody("update-1", "Do the new thing")))
	putResponse, err := client.Do(putRequest)
	if err != nil {
		t.Fatal(err)
	}
	if putResponse.StatusCode != http.StatusOK {
		t.Fatalf("put status=%d body=%s", putResponse.StatusCode, readBody(t, putResponse))
	}
	updated := decodeReminder(t, readBody(t, putResponse))
	if updated.Revision != 2 {
		t.Fatalf("updated=%+v", updated)
	}

	getResponse, err := client.Get(server.URL + "/api/reminders/" + created.ReminderID + "?history=1")
	if err != nil {
		t.Fatal(err)
	}
	var history struct {
		Reminder reminderJSON   `json:"reminder"`
		History  []reminderJSON `json:"history"`
	}
	if err := json.Unmarshal(readBody(t, getResponse), &history); err != nil || len(history.History) != 2 {
		t.Fatalf("history=%+v err=%v", history, err)
	}

	deleteRequest, _ := http.NewRequest(http.MethodDelete, server.URL+"/api/reminders/"+created.ReminderID, nil)
	deleteResponse, err := client.Do(deleteRequest)
	if err != nil {
		t.Fatal(err)
	}
	if deleteResponse.StatusCode != http.StatusNoContent {
		t.Fatalf("delete status=%d", deleteResponse.StatusCode)
	}
	after, err := client.Get(server.URL + "/api/reminders/" + created.ReminderID)
	if err != nil {
		t.Fatal(err)
	}
	if got := decodeReminder(t, readBody(t, after)); got.Status != "cancelled" {
		t.Fatalf("after=%+v", got)
	}
}

func TestReminderErrorsIncludeCorrectiveUsage(t *testing.T) {
	server, _ := newTestServer(t)
	tests := []struct {
		name, body, wantError string
	}{
		{"timezone-less", `{"run_at":"2026-08-15T14:30:00","prompt":"x"}`, "run_at must be RFC3339 with Z or an explicit UTC offset"},
		{"unknown-field", `{"surprise":true}`, `malformed request body: json: unknown field "surprise"`},
		{"bare-context-path", strings.Replace(validBody("bare", "x"), "repo:/workspace", "/workspace", 1), `context_refs[0] must use repo:/absolute/path (for example repo:/workspace/memory); got "/workspace"`},
		{"trailing-object", validBody("trailing", "x") + ` {}`, "request body must contain one JSON object"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			response, err := server.Client().Post(server.URL+"/api/reminders", "application/json", strings.NewReader(test.body))
			if err != nil {
				t.Fatal(err)
			}
			data := readBody(t, response)
			if response.StatusCode != http.StatusBadRequest {
				t.Fatalf("status=%d", response.StatusCode)
			}
			var payload struct {
				Error string         `json:"error"`
				Usage map[string]any `json:"usage"`
			}
			if err := json.Unmarshal(data, &payload); err != nil {
				t.Fatal(err)
			}
			if payload.Error != test.wantError || payload.Usage["request_body"] == nil || payload.Usage["endpoints"] == nil {
				t.Fatalf("payload=%+v", payload)
			}
		})
	}
}

func TestLatestReminderCollectionFiltersAfterSelectingRevision(t *testing.T) {
	server, _ := newTestServer(t)
	create, err := server.Client().Post(server.URL+"/api/reminders", "application/json", strings.NewReader(validBody("latest-create", "Original")))
	if err != nil {
		t.Fatal(err)
	}
	original := decodeReminder(t, readBody(t, create))
	request, _ := http.NewRequest("PUT", server.URL+"/api/reminders/"+original.ReminderID, strings.NewReader(validBody("latest-update", "Rescheduled")))
	response, err := server.Client().Do(request)
	if err != nil {
		t.Fatal(err)
	}
	updated := decodeReminder(t, readBody(t, response))
	if updated.Revision != 2 {
		t.Fatal("expected second revision")
	}
	for _, tc := range []struct {
		query string
		count int
	}{{"status=all", 2}, {"status=all&latest=1", 1}, {"status=cancelled&latest=1", 0}, {"status=scheduled&latest=1", 1}} {
		response, err := server.Client().Get(server.URL + "/api/reminders?" + tc.query)
		if err != nil {
			t.Fatal(err)
		}
		var body struct {
			Reminders []reminderJSON `json:"reminders"`
		}
		if err := json.Unmarshal(readBody(t, response), &body); err != nil {
			t.Fatal(err)
		}
		if len(body.Reminders) != tc.count {
			t.Fatalf("%s: got %d want %d", tc.query, len(body.Reminders), tc.count)
		}
		if tc.count == 1 && (body.Reminders[0].Revision != 2 || body.Reminders[0].Prompt != "Rescheduled") {
			t.Fatalf("not the current revision: %+v", body.Reminders)
		}
	}
}
