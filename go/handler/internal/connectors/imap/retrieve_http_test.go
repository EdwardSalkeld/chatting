package imap

import (
	"context"
	"encoding/json"
	"github.com/EdwardSalkeld/chatting/go/handler/internal/contracts"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

func jsonRequest(path string, body *strings.Reader) *http.Request {
	r := httptest.NewRequest(http.MethodPost, path, body)
	r.Header.Set("Content-Type", "application/json")
	return r
}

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
	c, err := New(Config{Host: "imap.example.com", Port: 993, Username: "bot@example.com", Password: "secret", AttachmentDir: t.TempDir(), ClientFactory: func(context.Context, ClientConfig) (Client, error) { return fake, nil }})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	RegisterRetrieveRoute(mux, c)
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

func TestRetrieveReportsAttachmentWriteFailure(t *testing.T) {
	root := filepath.Join(t.TempDir(), "not-a-directory")
	if err := os.WriteFile(root, []byte("x"), 0600); err != nil {
		t.Fatal(err)
	}
	raw := "From: a@example.com\r\nSubject: report\r\nMIME-Version: 1.0\r\nContent-Type: multipart/mixed; boundary=x\r\n\r\n--x\r\nContent-Type: application/octet-stream\r\nContent-Disposition: attachment; filename=report.gz\r\n\r\ndata\r\n--x--\r\n"
	fake := &fakeClient{messages: map[string][]byte{"42": []byte(raw)}}
	c, err := New(Config{Host: "imap.example.com", Port: 993, Username: "bot@example.com", Password: "secret", AttachmentDir: root, ClientFactory: func(context.Context, ClientConfig) (Client, error) { return fake, nil }})
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.Retrieve(context.Background(), "email:"+c.mailboxKey()+":1:42")
	if err == nil {
		t.Fatal("expected write error")
	}
	if len(fake.marked) != 0 {
		t.Fatal("marked message read")
	}
	envelopes, err := c.Poll(context.Background())
	if err != nil || len(envelopes) != 0 || len(fake.marked) != 0 {
		t.Fatalf("poll envelopes=%v err=%v marked=%v", envelopes, err, fake.marked)
	}
}

func TestRetrieveAttachmentAccessible(t *testing.T) {
	oldMask := syscall.Umask(0077)
	defer syscall.Umask(oldMask)
	raw := "From: a@example.com\r\nSubject: report\r\nMIME-Version: 1.0\r\nContent-Type: multipart/mixed; boundary=x\r\n\r\n--x\r\nContent-Type: application/gzip\r\nContent-Disposition: attachment; filename=report.gz\r\n\r\ndata\r\n--x--\r\n"
	fake := &fakeClient{messages: map[string][]byte{"42": []byte(raw)}}
	c, err := New(Config{Host: "imap.example.com", Port: 993, Username: "bot@example.com", Password: "secret", AttachmentDir: t.TempDir(), ClientFactory: func(context.Context, ClientConfig) (Client, error) { return fake, nil }})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(c.attachmentDir, 0750|os.ModeSetgid); err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	RegisterRetrieveRoute(mux, c)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, jsonRequest("/api/imap/retrieve", strings.NewReader(`{"id":"email:`+c.mailboxKey()+`:1:42"}`)))
	var result contracts.TaskEnvelope
	if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil || len(result.Attachments) != 1 {
		t.Fatalf("status=%d body=%s err=%v", w.Code, w.Body.String(), err)
	}
	u, err := url.Parse(result.Attachments[0].URI)
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(u.Path)
	if err != nil || string(data) != "data" {
		t.Fatalf("data=%q err=%v", data, err)
	}
	info, err := os.Stat(u.Path)
	if err != nil || info.Mode().Perm() != 0640 {
		t.Fatalf("attachment mode=%v err=%v", info, err)
	}
	rootInfo, err := os.Stat(c.attachmentDir)
	if err != nil {
		t.Fatal(err)
	}
	if info.Sys().(*syscall.Stat_t).Gid != rootInfo.Sys().(*syscall.Stat_t).Gid {
		t.Fatal("attachment did not inherit shared group")
	}
	for dir := filepath.Dir(u.Path); dir != c.attachmentDir; dir = filepath.Dir(dir) {
		info, err := os.Stat(dir)
		if err != nil || info.Mode().Perm() != 0750 || info.Mode()&os.ModeSetgid == 0 {
			t.Fatalf("directory mode=%v err=%v", info, err)
		}
	}
}

func TestSameNamedAttachmentsDoNotOverwrite(t *testing.T) {
	raw := "From: a@example.com\r\nMIME-Version: 1.0\r\nContent-Type: multipart/mixed; boundary=x\r\n\r\n--x\r\nContent-Disposition: attachment; filename=same.txt\r\n\r\none\r\n--x\r\nContent-Disposition: attachment; filename=same.txt\r\n\r\ntwo\r\n--x--\r\n"
	fake := &fakeClient{messages: map[string][]byte{"42": []byte(raw)}}
	c, err := New(Config{Host: "imap.example.com", Port: 993, Username: "bot@example.com", Password: "secret", AttachmentDir: t.TempDir(), ClientFactory: func(context.Context, ClientConfig) (Client, error) { return fake, nil }})
	if err != nil {
		t.Fatal(err)
	}
	envelope, err := c.Retrieve(context.Background(), "email:"+c.mailboxKey()+":1:42")
	if err != nil || len(envelope.Attachments) != 2 {
		t.Fatalf("attachments=%v err=%v", envelope.Attachments, err)
	}
	for i, want := range []string{"one", "two"} {
		u, err := url.Parse(envelope.Attachments[i].URI)
		if err != nil {
			t.Fatal(err)
		}
		got, err := os.ReadFile(u.Path)
		if err != nil || string(got) != want {
			t.Fatalf("attachment %d: %q %v", i, got, err)
		}
	}
}

func TestRejectUnsafeAttachmentID(t *testing.T) {
	root := t.TempDir()
	for _, id := range []string{"../outside", "/tmp/outside", ".", ".."} {
		if _, err := writeAttachment([]byte("x"), id, root, "report.gz", "application/gzip", 1); err == nil {
			t.Fatalf("accepted %q", id)
		}
	}
}

func TestAttachmentCannotFollowDirectorySymlinkOutsideRoot(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	if err := os.Symlink(outside, filepath.Join(root, "message")); err != nil {
		t.Fatal(err)
	}
	if _, err := writeAttachment([]byte("x"), "message", root, "report.gz", "application/gzip", 1); err == nil {
		t.Fatal("followed symlink outside attachment root")
	}
	if _, err := os.Stat(filepath.Join(outside, "1", "report.gz")); !os.IsNotExist(err) {
		t.Fatalf("unexpected outside file: %v", err)
	}
}
