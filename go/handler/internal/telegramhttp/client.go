package telegramhttp

import (
	"net/http"
	"time"
)

// NewClient keeps bot-token URLs and replayable message bodies at the configured endpoint.
func NewClient(timeout time.Duration) *http.Client {
	return &http.Client{
		Timeout: timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}
