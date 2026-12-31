package imap

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/EdwardSalkeld/chatting/go/handler/internal/contracts"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func jsonRequest(path string, body *strings.Reader) *http.Request {
	r := httptest.NewRequest(http.MethodPost, path, body)
	r.Header.Set("Content-Type", "application/json")
	return r
}

func TestRetrieveKnownMessageWithoutMarkingRead(t *testing.T) {
	fake := &fakeClient{messages: map[string][]byte{"42": []byte(buildRawEmail("sender@example.com", "report", "hello", ""))}}
	c, err := New(Config{Host: "imap.example.com", Port: 993, Username: "bot@example.com", Password: "secret", ClientFactory: func(context.Context, ClientConfig) (Client, error) { return fake, nil }})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	RegisterRetrieveRoute(mux, c, rejectFile)
	id := "email:" + c.mailboxKey() + ":1:42"
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, jsonRequest("/api/imap/retrieve", strings.NewReader(`{"id":"`+id+`"}`)))
	if w.Code != 200 || !strings.Contains(w.Body.String(), "hello") || len(fake.marked) != 0 {
		t.Fatalf("status=%d body=%s marked=%v", w.Code, w.Body.String(), fake.marked)
	}
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, jsonRequest("/api/imap/retrieve", strings.NewReader(`{"id":"email:wrong:1:42"}`)))
	if w.Code == 200 {
		t.Fatal("accepted wrong mailbox")
	}
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, jsonRequest("/api/imap/retrieve", strings.NewReader(`{"id":"email:`+c.mailboxKey()+`:2:42"}`)))
	if w.Code == 200 {
		t.Fatal("accepted stale UID validity")
	}
}

func TestListPagesAndDoesNotMarkRead(t *testing.T) {
	fake := &fakeClient{messages: map[string][]byte{"3": []byte(buildRawEmail("a@example.com", "third", "body", "")), "1": []byte(buildRawEmail("a@example.com", "first", "body", "")), "2": []byte(buildRawEmail("a@example.com", "second", "body", ""))}}
	c, err := New(Config{Host: "imap.example.com", Port: 993, Username: "bot@example.com", Password: "secret", ClientFactory: func(context.Context, ClientConfig) (Client, error) { return fake, nil }})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	RegisterRetrieveRoute(mux, c, rejectFile)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, jsonRequest("/api/imap/list", strings.NewReader(`{"start":"2026-12-01","end":"2026-12-31","limit":2}`)))
	if w.Code != 200 || !strings.Contains(w.Body.String(), "first") || !strings.Contains(w.Body.String(), "second") || strings.Contains(w.Body.String(), "third") {
		t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
	}
	if fake.searchCriterion != "SINCE 01-Dec-2026 BEFORE 01-Jan-2027" {
		t.Fatalf("search = %q", fake.searchCriterion)
	}
	cursor := "email:" + c.mailboxKey() + ":1:2"
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, jsonRequest("/api/imap/list", strings.NewReader(`{"start":"2026-12-01","end":"2026-12-31","limit":2,"after":"`+cursor+`"}`)))
	if w.Code != 200 || !strings.Contains(w.Body.String(), "third") || len(fake.marked) != 0 {
		t.Fatalf("status=%d body=%s marked=%v", w.Code, w.Body.String(), fake.marked)
	}
}

func rejectFile(context.Context, []byte) (string, error) {
	return "", errors.New("broker unavailable")
}

func TestRetrieveStoresAttachments(t *testing.T) {
	raw := "From: a@example.com\r\nMIME-Version: 1.0\r\nContent-Type: multipart/mixed; boundary=x\r\n\r\n--x\r\nContent-Disposition: attachment; filename=same.txt\r\n\r\none\r\n--x\r\nContent-Disposition: attachment; filename=same.txt\r\n\r\ntwo\r\n--x--\r\n"
	fake := &fakeClient{messages: map[string][]byte{"42": []byte(raw)}}
	c, err := New(Config{Host: "imap.example.com", Port: 993, Username: "bot@example.com", Password: "secret", ClientFactory: func(context.Context, ClientConfig) (Client, error) { return fake, nil }})
	if err != nil {
		t.Fatal(err)
	}
	retrieve := func(putFile func(context.Context, []byte) (string, error)) *httptest.ResponseRecorder {
		mux := http.NewServeMux()
		RegisterRetrieveRoute(mux, c, putFile)
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, jsonRequest("/api/imap/retrieve", strings.NewReader(`{"id":"email:`+c.mailboxKey()+`:1:42"}`)))
		return w
	}
	w := retrieve(func(_ context.Context, data []byte) (string, error) { return "bbmb://" + string(data), nil })
	var result contracts.TaskEnvelope
	if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil || len(result.Attachments) != 2 {
		t.Fatalf("status=%d body=%s err=%v", w.Code, w.Body.String(), err)
	}
	for i, want := range []string{"bbmb://one", "bbmb://two"} {
		if got := result.Attachments[i]; got.URI != want || got.Name == nil || *got.Name != "same.txt" {
			t.Errorf("attachment %d = %#v", i, got)
		}
	}
	if w := retrieve(rejectFile); w.Code != http.StatusBadGateway {
		t.Fatalf("storage failure returned %d", w.Code)
	}
	if len(fake.marked) != 0 {
		t.Fatal("marked message read")
	}
}
