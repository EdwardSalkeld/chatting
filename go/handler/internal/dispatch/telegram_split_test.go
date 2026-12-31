package dispatch

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/EdwardSalkeld/chatting/go/handler/internal/contracts"
)

func TestSplitTelegramTextKeepsEverythingWithinTheLimit(t *testing.T) {
	for name, body := range map[string]string{
		"paragraphs": strings.TrimSpace(strings.Repeat("Some **bold** words here.\n\n", 500)),
		"one line":   strings.TrimSpace(strings.Repeat("word ", 3000)),
		"unbroken":   strings.Repeat("x", 9000),
		"emoji":      strings.Repeat("🎉", 5000),
		"code":       "Before\n\n```go\n" + strings.Repeat("  a < b && c\n", 900) + "```\n\nAfter",
	} {
		t.Run(name, func(t *testing.T) {
			parts := splitTelegramText(body)
			if len(parts) < 2 {
				t.Fatalf("parts = %d", len(parts))
			}
			visible := func(value string) string {
				return strings.Join(strings.Fields(strings.NewReplacer("```go", "", "```", "").Replace(value)), "")
			}
			if visible(strings.Join(parts, "\n")) != visible(body) {
				t.Fatal("splitting lost or changed text")
			}
			for index, part := range parts {
				rendered := renderTelegramMarkdown(part)
				if length := telegramVisibleLength(rendered); length == 0 || length > telegramTextLimit {
					t.Fatalf("part %d length = %d", index, length)
				}
				if name == "code" && (strings.Contains(rendered, "```") || !strings.Contains(rendered, "<pre>  a")) {
					t.Fatalf("part %d lost its code block: %.80q", index, rendered)
				}
			}
		})
	}
}

func TestSplitTelegramTextAwkwardCodeFences(t *testing.T) {
	bodies := []string{strings.Repeat("w ", 2500) + "\n```" + strings.Repeat("x", 9000), "```\n" + strings.Repeat("y", 9000)}
	// Slide the cut across the closing fence.
	for size := 3780; size < 3810; size++ {
		bodies = append(bodies, "```go\n"+strings.Repeat("y", size)+"\n```\n"+strings.Repeat(" ", 10)+strings.Repeat("z", 400))
	}
	for _, body := range bodies {
		for index, part := range splitTelegramText(body) {
			if length := telegramVisibleLength(renderTelegramMarkdown(part)); length == 0 || length > telegramTextLimit {
				t.Fatalf("part %d length = %d", index, length)
			}
		}
	}
}

func TestSplitTelegramTextCountsVisibleCharactersOnly(t *testing.T) {
	body := strings.Repeat("[link](https://example.com/"+strings.Repeat("a", 100)+") ", 60)
	if parts := splitTelegramText(body); len(parts) != 1 || parts[0] != body {
		t.Fatalf("message that fits was split into %d parts", len(parts))
	}
}

func TestTelegramLongMessagesAndCaptions(t *testing.T) {
	long := strings.TrimSpace(strings.Repeat("word ", 1500))
	for _, test := range []struct {
		name, body string
		attach     bool
		failAt     int
		want       []string
		wantID     int64
	}{
		{"long text", long, false, 0, []string{"sendMessage", "sendMessage"}, 1},
		{"long caption", long[:1100], true, 0, []string{"sendPhoto", "sendMessage"}, 2},
		{"short caption", long[:1000], true, 0, []string{"sendPhoto"}, 1},
		{"failed part", long, false, 2, []string{"sendMessage", "sendMessage"}, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			var methods []string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				methods = append(methods, filepath.Base(r.URL.Path))
				var topic string
				if strings.HasSuffix(r.URL.Path, "/sendMessage") {
					topic = fmt.Sprint(recordTelegramJSONCall(t, r).payload["message_thread_id"])
				} else {
					call := recordTelegramMultipartCall(t, r)
					topic = call.fields["message_thread_id"]
					if _, captioned := call.fields["caption"]; captioned != (len(test.want) == 1) {
						t.Errorf("captioned = %v", captioned)
					}
				}
				if topic != "7" {
					t.Errorf("topic = %s", topic)
				}
				_ = json.NewEncoder(w).Encode(map[string]any{
					"ok": len(methods) != test.failAt, "result": map[string]any{"message_id": len(methods)},
				})
			}))
			defer server.Close()
			dir := t.TempDir()
			message := contracts.OutboundMessage{Channel: "telegram", Target: "1", Body: &test.body, Metadata: map[string]any{"message_thread_id": 7}}
			if test.attach {
				path := filepath.Join(dir, "photo.png")
				if err := os.WriteFile(path, []byte("image"), 0o600); err != nil {
					t.Fatal(err)
				}
				message.Attachment = &contracts.AttachmentRef{URI: path}
			}
			result, err := newTestTelegramSender(t, server.URL, dir).SendWithResult(context.Background(), "1", message)
			if (err != nil) != (test.failAt > 0) || result.MessageID != test.wantID {
				t.Fatalf("result = %+v, err = %v", result, err)
			}
			if strings.Join(methods, ",") != strings.Join(test.want, ",") {
				t.Fatalf("methods = %v", methods)
			}
		})
	}
}
