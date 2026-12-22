package jmap

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func fixture(t *testing.T, handler func(request *http.Request, body map[string]any, writer http.ResponseWriter)) (*Client, *int) {
	t.Helper()
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		calls++
		if request.Header.Get("Authorization") != "Bearer secret-token" {
			t.Errorf("missing or wrong bearer token")
		}
		body := map[string]any{}
		if request.Method == http.MethodPost {
			_ = json.NewDecoder(request.Body).Decode(&body)
		}
		handler(request, body, writer)
	}))
	t.Cleanup(server.Close)
	client := &Client{HTTP: server.Client(), Token: "secret-token", SessionURL: server.URL + "/jmap/session"}
	return client, &calls
}

// apiFixture serves the session document and hands every API call to handler.
func apiFixture(t *testing.T, handler func(body map[string]any, writer http.ResponseWriter)) *Client {
	client, _ := fixture(t, func(request *http.Request, body map[string]any, writer http.ResponseWriter) {
		if strings.HasSuffix(request.URL.Path, "/jmap/session") {
			fmt.Fprint(writer, sessionJSON("http://"+request.Host+"/jmap/api/"))
			return
		}
		handler(body, writer)
	})
	return client
}

func sessionJSON(apiURL string) string {
	return fmt.Sprintf(`{"apiUrl":%q,"primaryAccounts":{"urn:ietf:params:jmap:mail":"acct1"},
		"capabilities":{"urn:ietf:params:jmap:core":{"maxCallsInRequest":42},"urn:ietf:params:jmap:mail":{}}}`, apiURL)
}

func TestDownloadPDFUsesDiscoveredEndpointAndBoundsContent(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/session" {
			fmt.Fprintf(w, `{"apiUrl":"https://%s/api","downloadUrl":"https://%s/download/{accountId}/{blobId}/{name}?type={type}","primaryAccounts":{"urn:ietf:params:jmap:mail":"acct"}}`, r.Host, r.Host)
			return
		}
		if r.Header.Get("Authorization") != "Bearer secret" || r.URL.Path != "/download/acct/blob/attachment.pdf" {
			t.Errorf("unexpected attachment request")
		}
		fmt.Fprint(w, "%PDF-1.4 example")
	}))
	defer server.Close()
	client := &Client{HTTP: server.Client(), Token: "secret", SessionURL: server.URL + "/session"}
	data, err := client.DownloadPDF(context.Background(), "blob", 100)
	if err != nil || string(data) != "%PDF-1.4 example" {
		t.Fatalf("download: %q %v", data, err)
	}
	if _, err := client.DownloadPDF(context.Background(), "blob", 6); err == nil {
		t.Fatal("oversized attachment accepted")
	}
	client.session.DownloadURL = "https://attacker.example/{blobId}"
	if _, err := client.DownloadPDF(context.Background(), "blob", 100); err == nil {
		t.Fatal("untrusted download host accepted")
	}
}

func TestFastmailRegionalDownloadHosts(t *testing.T) {
	for host, want := range map[string]bool{
		"www.fastmailusercontent.com":                      true,
		"phl-www.fastmailusercontent.com":                  true,
		"phl-www.fastmailusercontent.com.attacker.example": false,
		"evil.fastmailusercontent.com":                     false,
		"-www.fastmailusercontent.com":                     false,
		"www-fastmailusercontent.com":                      false,
	} {
		if got := fastmailDownloadHost.MatchString(host); got != want {
			t.Errorf("host %q: got %v, want %v", host, got, want)
		}
	}
}

type transportFunc func(*http.Request) (*http.Response, error)

func (f transportFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestDownloadPDFUsesRegionalFastmailHost(t *testing.T) {
	calls := 0
	client := &Client{
		Token: "secret", session: &Session{APIURL: "https://api.fastmail.com/jmap/api/", DownloadURL: "https://phl-www.fastmailusercontent.com/jmap/download/{accountId}/{blobId}/{name}?type={type}", AccountID: "acct"},
		HTTP: &http.Client{Transport: transportFunc(func(r *http.Request) (*http.Response, error) {
			calls++
			if r.URL.Hostname() != "phl-www.fastmailusercontent.com" || r.Header.Get("Authorization") != "Bearer secret" {
				t.Error("wrong download request")
			}
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("%PDF-1.4 test")), Header: make(http.Header)}, nil
		})},
	}
	if _, err := client.DownloadPDF(context.Background(), "blob", 100); err != nil || calls != 1 {
		t.Fatalf("download failed: %v calls=%d", err, calls)
	}
	client.session.DownloadURL = "https://phl-www.fastmailusercontent.com.attacker.example/{blobId}"
	if _, err := client.DownloadPDF(context.Background(), "blob", 100); err == nil || calls != 1 {
		t.Fatalf("untrusted download reached transport: %v calls=%d", err, calls)
	}
}

func TestSessionIsDiscoveredAndCached(t *testing.T) {
	client, calls := fixture(t, func(request *http.Request, _ map[string]any, writer http.ResponseWriter) {
		if !strings.HasSuffix(request.URL.Path, "/jmap/session") {
			t.Fatalf("unexpected path %s", request.URL.Path)
		}
		fmt.Fprint(writer, sessionJSON("https://region.example/jmap/api/"))
	})
	for range 3 {
		session, err := client.Session(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		// The API URL is regional and must come from the session, never a constant.
		if session.APIURL != "https://region.example/jmap/api/" || session.AccountID != "acct1" || session.MaxCallsInRequest != 42 {
			t.Fatalf("%+v", session)
		}
	}
	if *calls != 1 {
		t.Fatalf("session fetched %d times, want 1", *calls)
	}
}

func TestStaleStateIsReportedDistinctly(t *testing.T) {
	client := apiFixture(t, func(_ map[string]any, writer http.ResponseWriter) {
		fmt.Fprint(writer, `{"methodResponses":[["error",{"type":"cannotCalculateChanges"},"c0"]]}`)
	})
	_, err := client.Changes(context.Background(), "old-state", 10)
	if !errors.Is(err, ErrCannotCalculateChanges) {
		t.Fatalf("want ErrCannotCalculateChanges, got %v", err)
	}
}

func TestBodyTextPrefersTextConvertsHTMLAndSeparatesFailures(t *testing.T) {
	cases := []struct {
		name  string
		email Email
		want  Body
	}{
		{"plain text wins", Email{
			TextBody:   []BodyPart{{PartID: "1"}},
			HTMLBody:   []BodyPart{{PartID: "2"}},
			BodyValues: map[string]BodyValue{"1": {Value: " plain "}, "2": {Value: "<p>html</p>"}},
		}, Body{Text: "plain"}},
		{"html is converted, not passed through", Email{
			HTMLBody:   []BodyPart{{PartID: "2"}},
			BodyValues: map[string]BodyValue{"2": {Value: "<style>.a{color:red}</style><p>50% off</p>"}},
		}, Body{Text: "50% off", HTML: true}},
		{"truncation is our limit, not a defect", Email{
			TextBody:   []BodyPart{{PartID: "1"}},
			BodyValues: map[string]BodyValue{"1": {Value: "cut", IsTruncated: true}},
		}, Body{Text: "cut", Truncated: true}},
		{"an encoding problem is a defect", Email{
			TextBody:   []BodyPart{{PartID: "1"}},
			BodyValues: map[string]BodyValue{"1": {Value: "mojibake", IsEncodingProblem: true}},
		}, Body{Text: "mojibake", Degraded: true}},
		{"a part that converts to nothing falls through", Email{
			HTMLBody:   []BodyPart{{PartID: "1"}, {PartID: "2"}},
			BodyValues: map[string]BodyValue{"1": {Value: `<img src="x.png">`}, "2": {Value: "<p>real words</p>"}},
		}, Body{Text: "real words", HTML: true}},
		{"no usable body at all is degraded", Email{}, Body{Degraded: true}},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			if got := test.email.BodyText(); got != test.want {
				t.Fatalf("got %+v want %+v", got, test.want)
			}
		})
	}
}

func TestBodyTextUsesUsefulHTMLInsteadOfAnUnhelpfulTextAlternative(t *testing.T) {
	cases := []struct {
		name, plain, html, want string
		encodingProblem         bool
		wantHTML                bool
	}{
		{"browser placeholder", "Your email software can't display HTML emails. View the newsletter here: https://tracking.invalid/browser",
			"<p>The Sleep Out raised £12,000 for local homelessness support.</p>",
			"The Sleep Out raised £12,000 for local homelessness support.", false, true},
		{"tracking link dump", strings.Repeat("https://tracking.invalid/"+strings.Repeat("a", 100)+"\n", 10) + "Update profile",
			`<img alt="Family tickets: children visit free until 31 October" src="https://tracking.invalid/image">`,
			"Family tickets: children visit free until 31 October", false, true},
		{"degraded text", "badly decoded order text", "<p>Your order has shipped today.</p>",
			"Your order has shipped today.", true, true},
		{"substantially abridged text", "October newsletter",
			"<p>October newsletter: the charity's sleep out raised £12,000 for local homelessness support. Donations will fund outreach, hot meals and emergency accommodation throughout winter.</p>",
			"October newsletter: the charity's sleep out raised £12,000 for local homelessness support. Donations will fund outreach, hot meals and emergency accommodation throughout winter.", false, true},
		{"useful text is preserved", "Free shipping over £25 until Sunday", "<p>Free shipping over £25 until Sunday</p>",
			"Free shipping over £25 until Sunday", false, false},
		{"empty HTML does not erase text", "Free shipping over £25 until Sunday", `<img src="https://tracking.invalid/pixel">`,
			"Free shipping over £25 until Sunday", false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			email := Email{TextBody: []BodyPart{{PartID: "text"}}, HTMLBody: []BodyPart{{PartID: "html"}},
				BodyValues: map[string]BodyValue{
					"text": {Value: tc.plain, IsEncodingProblem: tc.encodingProblem},
					"html": {Value: tc.html, IsTruncated: true},
				}}
			body := email.BodyText()
			if body.Text != tc.want || body.HTML != tc.wantHTML || body.Degraded || body.Truncated != tc.wantHTML {
				t.Fatalf("got %+v, want text=%q HTML=%v", body, tc.want, tc.wantHTML)
			}
		})
	}
}

func TestFileMovesAndMarksReadInOneSet(t *testing.T) {
	var update map[string]any
	client := apiFixture(t, func(body map[string]any, writer http.ResponseWriter) {
		calls := body["methodCalls"].([]any)
		if len(calls) != 1 {
			t.Fatalf("want one atomic set, got %d calls", len(calls))
		}
		args := calls[0].([]any)[1].(map[string]any)
		update = args["update"].(map[string]any)
		fmt.Fprint(writer, `{"methodResponses":[["Email/set",{"updated":{"m1":null}},"c0"]]}`)
	})
	if err := client.File(context.Background(), "m1", "box9", true); err != nil {
		t.Fatal(err)
	}
	patch := update["m1"].(map[string]any)
	if boxes := patch["mailboxIds"].(map[string]any); len(boxes) != 1 || boxes["box9"] != true {
		t.Fatalf("mailboxIds %+v", boxes)
	}
	if patch["keywords/$seen"] != true {
		t.Fatalf("read flag not set in the same patch: %+v", patch)
	}
}

func TestFileReportsRefusal(t *testing.T) {
	client := apiFixture(t, func(_ map[string]any, writer http.ResponseWriter) {
		fmt.Fprint(writer, `{"methodResponses":[["Email/set",{"notUpdated":{"m1":{"type":"notFound"}}},"c0"]]}`)
	})
	err := client.File(context.Background(), "m1", "box9", false)
	if err == nil || !strings.Contains(err.Error(), "notFound") {
		t.Fatalf("want the refusal surfaced, got %v", err)
	}
}

func TestRequestErrorsNeverCarryTheToken(t *testing.T) {
	client, _ := fixture(t, func(request *http.Request, _ map[string]any, writer http.ResponseWriter) {
		if strings.HasSuffix(request.URL.Path, "/jmap/session") {
			http.Error(writer, "nope", http.StatusUnauthorized)
			return
		}
	})
	_, err := client.Session(context.Background())
	if err == nil {
		t.Fatal("expected failure")
	}
	if strings.Contains(err.Error(), "secret-token") {
		t.Fatalf("token leaked into error: %v", err)
	}
}
