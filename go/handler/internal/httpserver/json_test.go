package httpserver

import (
	"strings"
	"testing"
)

func TestDecodeJSON(t *testing.T) {
	tests := []struct {
		name, body, wantError string
	}{
		{"one object with trailing whitespace", "{\"name\":\"daily\"}\n\t ", ""},
		{"empty body", "", "malformed request body: EOF"},
		{"incomplete object", `{"name":`, "malformed request body: unexpected EOF"},
		{"unknown field", `{"extra":true}`, `malformed request body: json: unknown field "extra"`},
		{"second object", `{"name":"daily"} {}`, "request body must contain one JSON object"},
		{"trailing junk", `{"name":"daily"} junk`, "request body must contain one JSON object"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var result struct {
				Name string `json:"name"`
			}
			err := DecodeJSON(strings.NewReader(test.body), &result)
			if test.wantError != "" {
				if err == nil || err.Error() != test.wantError {
					t.Fatalf("error = %v, want %q", err, test.wantError)
				}
				return
			}
			if err != nil || result.Name != "daily" {
				t.Fatalf("name = %q, error = %v", result.Name, err)
			}
		})
	}
}
