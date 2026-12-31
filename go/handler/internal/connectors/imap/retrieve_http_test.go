package imap

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRetrieveKnownMessageWithoutMarkingRead(t *testing.T) {
	fake := &fakeClient{messages: map[string][]byte{"42": []byte(buildRawEmail("sender@example.com", "report", "hello", ""))}}
	c, err := New(Config{Host: "imap.example.com", Port: 993, Username: "bot@example.com", Password: "secret", AttachmentDir: t.TempDir(), ClientFactory: func(context.Context, ClientConfig) (Client, error) { return fake, nil }})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	RegisterRetrieveRoute(mux, c)
	id := "email:" + c.mailboxKey() + ":1:42"
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/imap/retrieve", strings.NewReader(`{"id":"`+id+`"}`)))
	if w.Code != 200 || !strings.Contains(w.Body.String(), "hello") || len(fake.marked) != 0 {
		t.Fatalf("status=%d body=%s marked=%v", w.Code, w.Body.String(), fake.marked)
	}
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/imap/retrieve", strings.NewReader(`{"id":"email:wrong:1:42"}`)))
	if w.Code == 200 {
		t.Fatal("accepted wrong mailbox")
	}
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/imap/retrieve", strings.NewReader(`{"id":"email:`+c.mailboxKey()+`:2:42"}`)))
	if w.Code == 200 {
		t.Fatal("accepted stale UID validity")
	}
}
