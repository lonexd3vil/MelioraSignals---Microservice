// Command signals is Meliora Signals: telemetry ingest that batches points for
// Analytics Engine and queue jobs.
//
// It holds no Cloudflare credentials. The Worker in ./worker has the bindings;
// this service signs batches and retries them.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/lonexd3vil/meliora-signals/internal/api"
	"github.com/lonexd3vil/meliora-signals/internal/config"
	"github.com/lonexd3vil/meliora-signals/internal/ingest"
	"github.com/lonexd3vil/meliora-signals/internal/sink"
)

// Version is set at build time:
//
//	go build -ldflags "-X main.Version=$(git describe --tags --always)"
var Version = "dev"

func main() {
	if err := run(); err != nil {
		slog.Error("meliora-signals stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	logger := newLogger(cfg)

	var destination sink.Sink
	switch cfg.Sink {
	case config.SinkLog:
		destination = sink.Log{Logger: logger}
		logger.Warn("using the log sink: nothing is stored and this must not be deployed")
	default:
		destination = sink.NewWorker(cfg.SinkURL, cfg.SinkSecret, cfg.MaxAttempts, cfg.RequestTimeout)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	metrics := &ingest.Metrics{}
	buffer := ingest.NewBuffer(destination, cfg.QueueSize, cfg.BatchSize, cfg.FlushInterval, logger, metrics)
	buffer.Start(ctx)

	server := &http.Server{
		Addr:              cfg.Addr(),
		Handler:           api.New(cfg, buffer, destination, logger, metrics, Version),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      20 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	failed := make(chan error, 1)
	go func() {
		logger.Info("listening", "addr", cfg.Addr(), "env", cfg.Env, "sink", destination.Name(), "version", Version)
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			failed <- err
		}
	}()

	select {
	case err := <-failed:
		return err
	case <-ctx.Done():
		logger.Info("shutting down")
	}

	shutdown, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdown); err != nil {
		return err
	}

	// Points already accepted are flushed once before exit. The buffer's own
	// deadline is short: a sink outage must not hold a deploy open.
	drain, cancelDrain := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelDrain()
	if err := buffer.Close(drain); err != nil {
		logger.Warn("some telemetry could not be flushed", "error", err)
	}
	return nil
}

func newLogger(cfg config.Config) *slog.Logger {
	level := slog.LevelInfo
	switch strings.ToLower(cfg.LogLevel) {
	case "debug":
		level = slog.LevelDebug
	case "warn", "warning":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	}
	options := &slog.HandlerOptions{Level: level}
	if cfg.Env == "development" {
		return slog.New(slog.NewTextHandler(os.Stdout, options))
	}
	return slog.New(slog.NewJSONHandler(os.Stdout, options))
}
