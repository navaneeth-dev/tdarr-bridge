package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const webhookPassword = " example:password "

func credentialFile(t *testing.T, value string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "credential")
	if err := os.WriteFile(path, []byte(value), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func configure(t *testing.T, baseURL string) {
	t.Helper()
	t.Setenv("LISTEN_ADDR", "localhost:0")
	t.Setenv("TDARR_URL", baseURL)
	t.Setenv("WEBHOOK_PASSWORD_FILE", credentialFile(t, webhookPassword+"\r\n"))
	t.Setenv("TDARR_API_KEY_FILE", "")
	t.Setenv("STATE_DIR", filepath.Join(t.TempDir(), "queue"))
	t.Setenv("MAPPINGS_JSON", `[
		{"source":"/incoming/movies","target":"/media/movies","library":"movies"},
		{"source":"/incoming/tv","target":"/media/tv","library":"shows"}
	]`)
}

func mustConfig(t *testing.T) config {
	t.Helper()
	cfg, err := loadConfig()
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func TestConfigErrors(t *testing.T) {
	configure(t, "https://example.invalid")
	for _, tc := range []struct{ name, key, value string }{
		{"missing state", "STATE_DIR", ""},
		{"missing URL", "TDARR_URL", ""},
		{"wrong scheme", "TDARR_URL", "file:///media"},
		{"credentials in URL", "TDARR_URL", "https://user:private-value@example.invalid"},
		{"key in URL", "TDARR_URL", "https://example.invalid?key=private-value"},
		{"malformed JSON", "MAPPINGS_JSON", "["},
		{"missing mappings", "MAPPINGS_JSON", "[]"},
		{"missing password", "WEBHOOK_PASSWORD_FILE", ""},
		{"empty password", "WEBHOOK_PASSWORD_FILE", credentialFile(t, "\n")},
		{"missing key file", "TDARR_API_KEY_FILE", filepath.Join(t.TempDir(), "absent")},
		{"multiline key", "TDARR_API_KEY_FILE", credentialFile(t, "private-value\nsecond line")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(tc.key, tc.value)
			_, err := loadConfig()
			if err == nil || !strings.Contains(err.Error(), tc.key) || strings.Contains(err.Error(), "private-value") {
				t.Fatalf("expected a redacted error identifying %s, got %v", tc.key, err)
			}
		})
	}
}
