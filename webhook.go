package main

import (
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"io"
	"log/slog"
	"net/http"

	"github.com/navaneeth-dev/tdarr-bridge/internal/events"
)

const maxEventBytes = 4 << 20

func routes(cfg config, enqueue func(events.Changes) error) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "ok\n")
	})
	mux.HandleFunc("POST /api/events", func(w http.ResponseWriter, r *http.Request) {
		user, password, ok := r.BasicAuth()
		digest := sha256.Sum256([]byte(password))
		if !ok || user != "tdarr" || subtle.ConstantTimeCompare(digest[:], cfg.passwordHash[:]) != 1 {
			w.Header().Set("WWW-Authenticate", `Basic realm="tdarr-bridge"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}

		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxEventBytes))
		if err != nil {
			var tooLarge *http.MaxBytesError
			if errors.As(err, &tooLarge) {
				http.Error(w, "webhook too large", http.StatusRequestEntityTooLarge)
			} else {
				http.Error(w, "cannot read webhook", http.StatusBadRequest)
			}
			return
		}
		batches, err := cfg.mapper.Translate(body)
		if err != nil {
			http.Error(w, "invalid webhook", http.StatusBadRequest)
			return
		}
		if len(batches) == 0 {
			w.WriteHeader(http.StatusOK)
			return
		}
		if err := enqueue(batches); err != nil {
			slog.Error("cannot persist webhook", "error", err)
			http.Error(w, "queue unavailable", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusAccepted)
	})
	return mux
}
