package dispatch

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptrace"
	"net/textproto"
	"sync/atomic"
)

// notSentError marks a temporary failure in which the upstream service certainly
// did not accept the message, so sending it again cannot create a duplicate.
// A timeout after the message was handed over is ambiguous and never qualifies.
type notSentError struct{ error }

func (err notSentError) Unwrap() error { return err.error }

// IsNotSent reports whether err certainly left the message unsent.
func IsNotSent(err error) bool {
	var target notSentError
	return errors.As(err, &target)
}

// DoTrackingConnection sends request and marks the error as not sent when no
// connection was ever obtained (DNS, connect or TLS failure).
func DoTrackingConnection(client *http.Client, request *http.Request) (*http.Response, error) {
	var connected atomic.Bool
	trace := &httptrace.ClientTrace{GotConn: func(httptrace.GotConnInfo) { connected.Store(true) }}
	response, err := client.Do(request.WithContext(httptrace.WithClientTrace(request.Context(), trace)))
	if err != nil && !connected.Load() && !errors.Is(err, context.Canceled) {
		return nil, notSentError{err}
	}
	return response, err
}

// smtpNotSent classifies a failure before the server took responsibility for the
// message. Only an explicit 5xx reply is a permanent rejection.
func smtpNotSent(err error) error {
	var reply *textproto.Error
	if errors.Is(err, context.Canceled) || (errors.As(err, &reply) && reply.Code >= 500) {
		return err
	}
	return notSentError{err}
}
