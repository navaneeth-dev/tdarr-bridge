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
	scanURL string
	crudURL string
	apiKey  string
	client  http.Client
}

func newTdarr(cfg config) *tdarr {
	return &tdarr{
		scanURL: cfg.scanURL,
		crudURL: cfg.crudURL,
		apiKey:  cfg.apiKey,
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
	return t.post(ctx, t.scanURL, payload)
}

// forget removes only the FileJSONDB record. No media deletion or job
// cancellation endpoint is involved.
func (t *tdarr) forget(ctx context.Context, path string) error {
	var payload struct {
		Data struct {
			Collection string `json:"collection"`
			Mode       string `json:"mode"`
			DocID      string `json:"docID"`
		} `json:"data"`
	}
	payload.Data.Collection = "FileJSONDB"
	payload.Data.Mode = "removeOne"
	payload.Data.DocID = path
	return t.post(ctx, t.crudURL, payload)
}

func (t *tdarr) post(ctx context.Context, endpoint string, payload any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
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
			return errors.New("Tdarr request timed out")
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
