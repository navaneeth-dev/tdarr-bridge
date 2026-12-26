package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/navaneeth-dev/tdarr-bridge/internal/queue"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		slog.Error("bridge stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", cfg.listenAddr)
	if err != nil {
		return err
	}
	return serve(ctx, listener, cfg)
}

func serve(ctx context.Context, listener net.Listener, cfg config) (err error) {
	defer listener.Close()
	if err := os.MkdirAll(cfg.stateDir, 0700); err != nil {
		return fmt.Errorf("create state directory: %w", err)
	}
	q, err := queue.Open(cfg.stateDir)
	if err != nil {
		return fmt.Errorf("open queue: %w", err)
	}
	defer func() { err = errors.Join(err, q.Close()) }()

	srv := &http.Server{
		Handler:           routes(cfg, q.Enqueue),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    16 << 10,
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stopped := make(chan error, 1)
	go func() {
		stopped <- srv.Serve(listener)
		cancel()
	}()
	slog.Info("bridge listening", "address", listener.Addr())
	client := newTdarr(cfg)
	q.Run(ctx, client.forget, client.scan)

	// Let in-flight webhooks commit before closing the queue. Unsent work stays on disk.
	shutdown, stop := context.WithTimeout(context.Background(), 15*time.Second)
	defer stop()
	err = srv.Shutdown(shutdown)
	if err != nil {
		srv.Close()
	}
	if serveErr := <-stopped; !errors.Is(serveErr, http.ErrServerClosed) {
		return errors.Join(err, serveErr)
	}
	return err
}
