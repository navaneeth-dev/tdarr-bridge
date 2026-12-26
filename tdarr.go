package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"
)

type tdarr struct {
	url    string
	apiKey string
	client http.Client
}

func newTdarr(cfg config) *tdarr {
	return &tdarr{
		url:    cfg.scanURL,
		apiKey: cfg.apiKey,
		client: http.Client{
			Timeout: 8 * time.Second,
			// A redirect must never forward the API key or turn a scan into a GET.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

func (t *tdarr) scan(ctx context.Context, library string, paths []string) error {
	var payload struct {
		Data struct {
			ScanConfig struct {
				DBID        string   `json:"dbID"`
				Mode        string   `json:"mode"`
				ArrayOrPath []string `json:"arrayOrPath"`
			} `json:"scanConfig"`
		} `json:"data"`
	}
	payload.Data.ScanConfig.DBID = library
	payload.Data.ScanConfig.Mode = "scanFolderWatcher"
	payload.Data.ScanConfig.ArrayOrPath = paths
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if t.apiKey != "" {
		req.Header.Set("x-api-key", t.apiKey)
	}
	resp, err := t.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, context.DeadlineExceeded) {
			return errors.New("Tdarr scan timed out")
		}
		return errors.New("Tdarr request failed")
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("Tdarr returned HTTP %d", resp.StatusCode)
	}
	return nil
}
