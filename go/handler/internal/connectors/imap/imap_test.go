package imap

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	handlerconfig "github.com/EdwardSalkeld/chatting/go/handler/internal/config"
	"github.com/EdwardSalkeld/chatting/go/handler/internal/contracts"
	handlerruntime "github.com/EdwardSalkeld/chatting/go/handler/internal/runtime"
	"github.com/EdwardSalkeld/chatting/go/handler/internal/state/sqlite"
)

type retryBroker struct {
	fail      bool
	published int
}

func TestConfiguredAttachmentDirectory(t *testing.T) {
	dir := t.TempDir()
	connector, err := New(Config{Host: "imap.example.com", Port: 993, Username: "bot@example.com", Password: "secret", AttachmentDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if connector.attachmentDir != dir {
		t.Fatalf("attachment directory = %q, want %q", connector.attachmentDir, dir)
	}
}

func (b *retryBroker) EnsureQueue(context.Context, string) error { return nil }
func (b *retryBroker) PublishJSON(context.Context, string, map[string]any) (string, error) {
	if b.fail {
		return "", errors.New("unavailable")
	}
	b.published++
	return "guid", nil
}

func TestPublishFailureLeavesMailUnseenUntilRetry(t *testing.T) {
	ctx := context.Background()
	store, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	raw := buildRawEmail("alice@example.com", "hello", "body", "Sat, 28 Feb 2026 10:15:00 +0000")
	fake := &fakeClient{messages: map[string][]byte{"101": []byte(raw)}}
	connector, err := New(Config{Host: "imap.example.com", Port: 993, Username: "bot@example.com", Password: "secret", ClientFactory: func(context.Context, ClientConfig) (Client, error) { return fake, nil }})
	if err != nil {
		t.Fatal(err)
	}
	broker := &retryBroker{fail: true}
	runner, err := handlerruntime.NewRunner(handlerconfig.Defaults(), broker, store, []handlerruntime.Connector{connector}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := runner.PublishIngress(ctx); err == nil {
		t.Fatal("expected failed publish")
	}
	if len(fake.marked) != 0 {
		t.Fatal("failed publish marked message seen")
	}
	broker.fail = false
	if _, err := runner.PublishIngress(ctx); err != nil {
		t.Fatal(err)
	}
	if broker.published != 1 || len(fake.marked) != 1 || fake.marked[0] != "101" {
		t.Fatalf("published=%d seen=%v", broker.published, fake.marked)
	}
}

func TestAcknowledgementFailureRetriesWithoutRepublishing(t *testing.T) {
	ctx := context.Background()
	store, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	fake := &fakeClient{messages: map[string][]byte{"101": []byte(buildRawEmail("alice@example.com", "hello", "body", "Sat, 28 Feb 2026 10:15:00 +0000"))}, failMark: 1}
	connector, err := New(Config{Host: "imap.example.com", Port: 993, Username: "bot@example.com", Password: "secret", ClientFactory: func(context.Context, ClientConfig) (Client, error) { return fake, nil }})
	if err != nil {
		t.Fatal(err)
	}
	broker := &retryBroker{}
	runner, err := handlerruntime.NewRunner(handlerconfig.Defaults(), broker, store, []handlerruntime.Connector{connector}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := runner.PublishIngress(ctx); err == nil {
		t.Fatal("expected failed acknowledgement")
	}
	if _, err := runner.PublishIngress(ctx); err != nil {
		t.Fatal(err)
	}
	if broker.published != 1 || len(fake.marked) != 1 {
		t.Fatalf("published=%d seen=%v", broker.published, fake.marked)
	}
}

func TestPollNormalizesMessagesToEnvelopes(t *testing.T) {
	raw := buildRawEmail("alice@example.com", "Please summarize", "Summarize this inbox thread.", "Sat, 28 Feb 2026 10:15:00 +0000")
	raw = strings.Replace(raw, "\r\n\r\n", "\r\nMessage-ID: <current@example.com>\r\nIn-Reply-To: <prior@example.com>\r\nReferences: <older@example.com> <prior@example.com>\r\n\r\n", 1)
	fake := &fakeClient{messages: map[string][]byte{"101": []byte(raw)}}
	connector, err := New(Config{
		Host:            "imap.example.com",
		Port:            993,
		Username:        "bot@example.com",
		Password:        "secret",
		ContextRefs:     []string{"repo:/home/edward/chatting"},
		SearchCriterion: "UNSEEN",
		ClientFactory: func(ctx context.Context, config ClientConfig) (Client, error) {
			return fake, nil
		},
		Now: func() time.Time {
			return time.Date(2026, 2, 28, 10, 30, 0, 0, time.UTC)
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	envelopes, err := connector.Poll(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	if len(envelopes) != 1 {
		t.Fatalf("len(envelopes) = %d", len(envelopes))
	}
	envelope := envelopes[0]
	if envelope.Source != "email" {
		t.Fatalf("Source = %q", envelope.Source)
	}
	if envelope.Actor == nil || *envelope.Actor != "alice@example.com" {
		t.Fatalf("Actor = %#v", envelope.Actor)
	}
	if envelope.ReplyChannel.Target != "alice@example.com" {
		t.Fatalf("ReplyChannel.Target = %q", envelope.ReplyChannel.Target)
	}
	if envelope.ReplyChannel.Metadata["message_id"] != "<current@example.com>" || envelope.ReplyChannel.Metadata["in_reply_to"] != "<prior@example.com>" || envelope.ReplyChannel.Metadata["references"] != "<older@example.com> <prior@example.com>" {
		t.Fatalf("ReplyChannel.Metadata = %#v", envelope.ReplyChannel.Metadata)
	}
	if envelope.DedupeKey != "email:"+connector.mailboxKey()+":1:101" {
		t.Fatalf("DedupeKey = %q", envelope.DedupeKey)
	}
	if envelope.Content != "Subject: Please summarize\n\nSummarize this inbox thread." {
		t.Fatalf("Content = %q", envelope.Content)
	}
	if !envelope.ReceivedAt.Equal(time.Date(2026, 2, 28, 10, 15, 0, 0, time.UTC)) {
		t.Fatalf("ReceivedAt = %s", envelope.ReceivedAt.Format(time.RFC3339))
	}
	if len(envelope.ContextRefs) != 1 || envelope.ContextRefs[0] != "repo:/home/edward/chatting" {
		t.Fatalf("ContextRefs = %#v", envelope.ContextRefs)
	}
	if !fake.loggedOut {
		t.Fatal("client was not logged out")
	}
	if len(fake.marked) != 0 {
		t.Fatal("poll marked the message seen before publication")
	}
	if err := connector.AckEnvelope(context.Background(), envelope.ID); err != nil {
		t.Fatal(err)
	}
	if len(fake.marked) != 1 || fake.marked[0] != "101" {
		t.Fatalf("marked = %v", fake.marked)
	}
	if err := connector.AckEnvelope(context.Background(), "email:"+connector.mailboxKey()+":2:101"); err == nil {
		t.Fatal("accepted stale UIDVALIDITY")
	}
}

func TestPollFallsBackToNowForInvalidDateHeader(t *testing.T) {
	raw := buildRawEmail("alice@example.com", "No Date", "Body", "not-a-date")
	fallback := time.Date(2026, 2, 28, 11, 0, 0, 0, time.UTC)
	envelopes := pollRaw(t, "201", raw, fallback)
	if !envelopes[0].ReceivedAt.Equal(fallback) {
		t.Fatalf("ReceivedAt = %s", envelopes[0].ReceivedAt.Format(time.RFC3339))
	}
}

func TestPollUsesUsernameAsReplyTargetWhenFromAddressIsMissing(t *testing.T) {
	raw := "To: bot@example.com\r\nSubject: No Sender\r\nDate: Sat, 28 Feb 2026 10:15:00 +0000\r\n\r\nBody"
	envelopes := pollRaw(t, "301", raw, time.Time{})
	if envelopes[0].Actor != nil {
		t.Fatalf("Actor = %#v", envelopes[0].Actor)
	}
	if envelopes[0].ReplyChannel.Target != "bot@example.com" {
		t.Fatalf("ReplyChannel.Target = %q", envelopes[0].ReplyChannel.Target)
	}
}

func TestPollFallsBackToHTMLBodyWhenPlainTextIsMissing(t *testing.T) {
	raw := "From: alice@example.com\r\n" +
		"To: bot@example.com\r\n" +
		"Subject: HTML only\r\n" +
		"Date: Sat, 28 Feb 2026 10:15:00 +0000\r\n" +
		"Content-Type: multipart/alternative; boundary=alt\r\n" +
		"\r\n" +
		"--alt\r\n" +
		"Content-Type: text/html; charset=utf-8\r\n" +
		"\r\n" +
		"<div>Hello <b>there</b></div><p>Second &amp; line</p>\r\n" +
		"--alt--\r\n"
	envelopes := pollRaw(t, "401", raw, time.Time{})

	if envelopes[0].Content != "Subject: HTML only\n\nHello there\nSecond & line" {
		t.Fatalf("Content = %q", envelopes[0].Content)
	}
}

func TestPollExtractsNestedPlainTextAndAttachments(t *testing.T) {
	raw := "From: alice@example.com\r\n" +
		"To: bot@example.com\r\n" +
		"Subject: Forwarded policy\r\n" +
		"Date: Sat, 28 Feb 2026 10:15:00 +0000\r\n" +
		"Content-Type: multipart/mixed; boundary=outer\r\n" +
		"\r\n" +
		"--outer\r\n" +
		"Content-Type: multipart/alternative; boundary=inner\r\n" +
		"\r\n" +
		"--inner\r\n" +
		"Content-Type: text/plain; charset=utf-8\r\n" +
		"\r\n" +
		"Policy details go here.\r\n" +
		"--inner--\r\n" +
		"--outer\r\n" +
		"Content-Type: application/pdf\r\n" +
		"Content-Disposition: attachment; filename=\"policy.pdf\"\r\n" +
		"Content-Transfer-Encoding: base64\r\n" +
		"\r\n" +
		"JVBERi0xLjQK\r\n" +
		"--outer--\r\n"
	envelopes := pollRaw(t, "402", raw, time.Time{})

	envelope := envelopes[0]
	if envelope.Content != "Subject: Forwarded policy\n\nPolicy details go here." {
		t.Fatalf("Content = %q", envelope.Content)
	}
	if len(envelope.Attachments) != 1 {
		t.Fatalf("len(Attachments) = %d", len(envelope.Attachments))
	}
	if envelope.Attachments[0].Name == nil || *envelope.Attachments[0].Name != "policy.pdf" {
		t.Fatalf("Attachment name = %#v", envelope.Attachments[0].Name)
	}
	if _, err := os.Stat(strings.TrimPrefix(envelope.Attachments[0].URI, "file://")); err != nil {
		t.Fatalf("attachment path missing: %v", err)
	}
}

// pollRaw polls a connector whose mailbox holds only raw under uid; a zero now
// leaves the connector's clock at its default.
func pollRaw(t *testing.T, uid string, raw string, now time.Time) []contracts.TaskEnvelope {
	t.Helper()
	config := Config{
		Host: "imap.example.com", Port: 993, Username: "bot@example.com", Password: "secret",
		ClientFactory: func(context.Context, ClientConfig) (Client, error) {
			return &fakeClient{messages: map[string][]byte{uid: []byte(raw)}}, nil
		},
	}
	if !now.IsZero() {
		config.Now = func() time.Time { return now }
	}
	connector, err := New(config)
	if err != nil {
		t.Fatal(err)
	}
	connector.attachmentDir = t.TempDir()
	if _, err := connector.toEnvelope("1", uid, []byte(raw)); err != nil {
		t.Fatalf("decode message: %v", err)
	}
	envelopes, err := connector.Poll(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return envelopes
}

type fakeClient struct {
	messages        map[string][]byte
	loggedOut       bool
	marked          []string
	failMark        int
	searchCriterion string
}

func (client *fakeClient) Login(username string, password string) error {
	return nil
}

func (client *fakeClient) Select(mailbox string) error {
	return nil
}

func (client *fakeClient) UIDValidity() string { return "1" }

func (client *fakeClient) MarkSeen(uid string) error {
	if client.failMark > 0 {
		client.failMark--
		return errors.New("temporary failure")
	}
	client.marked = append(client.marked, uid)
	return nil
}

func (client *fakeClient) Search(criterion string) ([]string, error) {
	client.searchCriterion = criterion
	uids := make([]string, 0, len(client.messages))
	for uid := range client.messages {
		uids = append(uids, uid)
	}
	return uids, nil
}

func (client *fakeClient) FetchRFC822(uid string) ([]byte, error) {
	return client.messages[uid], nil
}

func (client *fakeClient) Logout() error {
	client.loggedOut = true
	return nil
}

func buildRawEmail(sender string, subject string, body string, date string) string {
	return "From: " + sender + "\r\n" +
		"To: bot@example.com\r\n" +
		"Subject: " + subject + "\r\n" +
		"Date: " + date + "\r\n" +
		"Content-Type: text/plain; charset=utf-8\r\n" +
		"\r\n" +
		body
}
