package main

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"

	"github.com/navaneeth-dev/tdarr-bridge/internal/events"
)

type config struct {
	listenAddr   string
	stateDir     string
	passwordHash [sha256.Size]byte
	mapper       *events.Mapper
	scanURL      string
	crudURL      string
	apiKey       string
}

func loadConfig() (config, error) {
	cfg := config{
		listenAddr: os.Getenv("LISTEN_ADDR"),
		stateDir:   os.Getenv("STATE_DIR"),
	}
	if cfg.listenAddr == "" {
		cfg.listenAddr = ":5004"
	}
	if cfg.stateDir == "" {
		return config{}, errors.New("STATE_DIR is required")
	}

	base, err := url.Parse(os.Getenv("TDARR_URL"))
	if err != nil || (base.Scheme != "http" && base.Scheme != "https") || base.Hostname() == "" ||
		base.User != nil || base.RawQuery != "" || base.ForceQuery || base.Fragment != "" {
		return config{}, errors.New("TDARR_URL must be an HTTP(S) base URL without credentials, query or fragment")
	}
	cfg.scanURL = base.JoinPath("api/v2/scan-files").String()
	cfg.crudURL = base.JoinPath("api/v2/cruddb").String()

	var mappings []events.Mapping
	if err := json.Unmarshal([]byte(os.Getenv("MAPPINGS_JSON")), &mappings); err != nil {
		return config{}, fmt.Errorf("MAPPINGS_JSON: %w", err)
	}
	cfg.mapper, err = events.New(mappings)
	if err != nil {
		return config{}, fmt.Errorf("MAPPINGS_JSON: %w", err)
	}

	password, err := credential("WEBHOOK_PASSWORD_FILE")
	if err != nil {
		return config{}, err
	}
	cfg.passwordHash = sha256.Sum256([]byte(password))
	if os.Getenv("TDARR_API_KEY_FILE") != "" {
		cfg.apiKey, err = credential("TDARR_API_KEY_FILE")
		if err != nil {
			return config{}, err
		}
	}
	return cfg, nil
}

func credential(name string) (string, error) {
	path := os.Getenv(name)
	if path == "" {
		return "", fmt.Errorf("%s is required", name)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("%s: %w", name, err)
	}
	value := strings.TrimRight(string(data), "\r\n")
	if value == "" || strings.ContainsAny(value, "\r\n\x00") {
		return "", fmt.Errorf("%s must contain one non-empty line", name)
	}
	return value, nil
}
