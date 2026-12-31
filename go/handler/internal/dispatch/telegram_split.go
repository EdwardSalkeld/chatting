package dispatch

import (
	"html"
	"regexp"
	"strings"
	"unicode/utf16"
)

// Telegram counts these limits in UTF-16 units after parsing the formatting.
const (
	telegramTextLimit    = 4096
	telegramCaptionLimit = 1024
	// Parts are cut from the Markdown source, so leave room for characters the
	// renderer adds and for reopened code fences.
	telegramPartLimit = 3800
)

var telegramTagPattern = regexp.MustCompile(`<[^>]*>`)

// telegramVisibleText strips formatting from rendered HTML. The renderer
// escapes literal angle brackets, so only tags match.
func telegramVisibleText(rendered string) string {
	return strings.TrimSpace(html.UnescapeString(telegramTagPattern.ReplaceAllString(rendered, "")))
}

func telegramVisibleLength(rendered string) int {
	return utf16Length(telegramVisibleText(rendered))
}

func utf16Length(value string) int {
	length := 0
	for _, r := range value {
		length += utf16.RuneLen(r)
	}
	return length
}

// splitTelegramText returns the body unchanged when it fits in one message.
// Otherwise it cuts at a paragraph, line or word boundary, in that order of
// preference, and keeps fenced code blocks fenced in every part.
func splitTelegramText(body string) []string {
	if telegramVisibleLength(renderTelegramMarkdown(body)) <= telegramTextLimit {
		return []string{body}
	}
	var parts []string
	add := func(part string) {
		// A cut beside a code fence can leave a part with nothing to show,
		// which Telegram would reject.
		if telegramVisibleText(renderTelegramMarkdown(part)) != "" {
			parts = append(parts, part)
		}
	}
	for utf16Length(body) > telegramPartLimit {
		end := telegramCut(body)
		part := body[:end]
		body = body[end:]
		if opening, marker := openFence(part); marker != "" {
			if len(opening) > 100 {
				// Not a real language name; repeating it could prevent progress.
				opening = marker
			}
			part = strings.TrimRight(part, "\n") + "\n" + marker
			body = opening + "\n" + strings.TrimPrefix(body, "\n")
		} else {
			body = strings.TrimLeft(body, "\n")
		}
		add(part)
	}
	add(body)
	return parts
}

// telegramCut returns the byte offset at which to end the next part.
func telegramCut(body string) int {
	limit, length := 0, 0
	for index, r := range body {
		length += utf16.RuneLen(r)
		if length > telegramPartLimit {
			limit = index
			break
		}
	}
	for _, separator := range []string{"\n\n", "\n", " "} {
		// Avoid very short parts when the only boundary is near the start.
		if index := strings.LastIndex(body[:limit], separator); index > limit/2 {
			return index + len(separator)
		}
	}
	return limit
}

// openFence returns the opening line and closing marker of a code fence left
// open at the end of part, or empty strings.
func openFence(part string) (opening string, marker string) {
	for _, line := range strings.Split(part, "\n") {
		trimmed := strings.TrimSpace(line)
		if marker != "" {
			if strings.HasPrefix(trimmed, marker) && strings.Trim(trimmed, marker[:1]) == "" {
				opening, marker = "", ""
			}
			continue
		}
		for _, character := range []string{"`", "~"} {
			run := len(trimmed) - len(strings.TrimLeft(trimmed, character))
			if run >= 3 && !(character == "`" && strings.Contains(trimmed[run:], "`")) {
				opening, marker = line, trimmed[:run]
			}
		}
	}
	return opening, marker
}
