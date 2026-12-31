package dispatch

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"strings"
	"testing"

	"github.com/EdwardSalkeld/chatting/go/handler/internal/contracts"
)

func TestTelegramOnlyRetriesWhatWasCertainlyNotSent(t *testing.T) {
	long := strings.Repeat("word ", 1500)
	for _, test := range []struct {
		name, body string
		failAt     int
		handler    http.HandlerFunc
		want       bool
	}{
		{"unreachable", "hi", 1, nil, true},
		{"rate limited", "hi", 1, reply(429, `{"ok":false,"error_code":429,"description":"Too Many Requests"}`), true},
		{"server error", "hi", 1, reply(500, `{"ok":false,"error_code":500}`), true},
		{"rejected", "hi", 1, reply(400, `{"ok":false,"error_code":400,"description":"chat not found"}`), false},
		{"no answer after sending", "hi", 1, func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }, false},
		{"second part rate limited", long, 2, reply(429, `{"ok":false,"error_code":429}`), false},
	} {
		t.Run(test.name, func(t *testing.T) {
			calls := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				if calls++; calls == test.failAt {
					test.handler(w, r)
					return
				}
				reply(200, `{"ok":true,"result":{"message_id":1}}`)(w, r)
			}))
			defer server.Close()
			if test.handler == nil {
				server.Close()
			}
			message := contracts.OutboundMessage{Channel: "telegram", Target: "1", Body: &test.body}
			_, err := Dispatcher{TelegramSender: newTestTelegramSender(t, server.URL)}.Dispatch(context.Background(), message, contracts.TaskEnvelope{})
			var failure MessageDispatchError
			if !errors.As(err, &failure) || failure.NotSent != test.want {
				t.Fatalf("err = %#v, want NotSent %v", err, test.want)
			}
		})
	}
}

func reply(status int, body string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}
}

type failingSMTPClient struct {
	fakeSMTPClient
	rcpt, body, quit error
}

func (client *failingSMTPClient) Rcpt(string) error { return client.rcpt }
func (client *failingSMTPClient) Quit() error       { return client.quit }
func (client *failingSMTPClient) Data() (io.WriteCloser, error) {
	return failingBody{client.body}, nil
}

type failingBody struct{ err error }

func (failingBody) Write(data []byte) (int, error) { return len(data), nil }
func (body failingBody) Close() error              { return body.err }

func TestSMTPOnlyRetriesWhatWasCertainlyNotSent(t *testing.T) {
	lost := errors.New("connection lost")
	for _, test := range []struct {
		name            string
		dial            error
		client          failingSMTPClient
		failed, notSent bool
	}{
		{"unreachable", lost, failingSMTPClient{}, true, true},
		{"greylisted", nil, failingSMTPClient{rcpt: &textproto.Error{Code: 451}}, true, true},
		{"unknown recipient", nil, failingSMTPClient{rcpt: &textproto.Error{Code: 550}}, true, false},
		{"body refused for now", nil, failingSMTPClient{body: &textproto.Error{Code: 452}}, true, true},
		{"lost after body", nil, failingSMTPClient{body: lost}, true, false},
		{"lost after acceptance", nil, failingSMTPClient{quit: lost}, false, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			sender, err := NewSMTPEmailSenderForTest(SMTPConfig{Host: "mail", Port: 25, FromAddress: "a@example.com"},
				func(context.Context, SMTPConfig) (SMTPClient, error) { return &test.client, test.dial })
			if err != nil {
				t.Fatal(err)
			}
			err = sender.Send(context.Background(), "b@example.com", "hi", nil)
			if (err != nil) != test.failed || IsNotSent(err) != test.notSent {
				t.Fatalf("err = %v, not sent = %v", err, IsNotSent(err))
			}
		})
	}
}
