package main

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/navaneeth-dev/tdarr-bridge/internal/events"
)

func TestWebhookResponses(t *testing.T) {
	configure(t, "https://example.invalid")
	const download = `{"eventType":"Download","movieFile":{"path":"/incoming/movies/Title.mkv"}}`
	const testEvent = `{"eventType":"Test","movie":{"folderPath":"C:\\example"}}`
	for _, tc := range []struct {
		name, user, password, body string
		status                     int
	}{
		{"no credentials", "", "", download, 401},
		{"wrong user", "other", webhookPassword, download, 401},
		{"wrong password", "tdarr", "incorrect", download, 401},
		{"spaces preserved", "tdarr", strings.TrimSpace(webhookPassword), testEvent, 401},
		{"test", "tdarr", webhookPassword, testEvent, 200},
		{"invalid JSON", "tdarr", webhookPassword, `{`, 400},
		{"oversized payload", "tdarr", webhookPassword, strings.Repeat(" ", maxEventBytes+1), 413},
		{"unmapped", "tdarr", webhookPassword, `{"eventType":"Download","movieFile":{"path":"/incoming/other/Title.mkv"}}`, 200},
		{"no paths", "tdarr", webhookPassword, `{"eventType":"MovieDelete","deletedFiles":true,"movie":{"folderPath":"/incoming/movies/Title"}}`, 200},
		{"queue failure", "tdarr", webhookPassword, download, 503},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			handler := routes(mustConfig(t), func(events.Changes) error {
				calls++
				return errors.New("storage full")
			})
			req := httptest.NewRequest(http.MethodPost, "/api/events", strings.NewReader(tc.body))
			if tc.user != "" {
				req.SetBasicAuth(tc.user, tc.password)
			}
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, req)
			if w.Code != tc.status || (w.Code == 401 && !strings.HasPrefix(w.Header().Get("WWW-Authenticate"), "Basic ")) {
				t.Fatalf("got %d %v, want %d", w.Code, w.Header(), tc.status)
			}
			if (calls != 0) != (tc.status == 503) || strings.Contains(w.Body.String(), "storage full") {
				t.Fatalf("unexpected persistence or leaked error: %d calls, body %q", calls, w.Body.String())
			}
		})
	}
}
