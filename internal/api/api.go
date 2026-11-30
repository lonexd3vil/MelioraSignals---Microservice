// Package api is Meliora Signals' HTTP surface: one ingest route, health and
// metrics. There is no read route — querying Analytics Engine is an operator's
// job through Cloudflare's SQL API, not an API this service invents.
package api

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"log/slog"

	"github.com/lonexd3vil/meliora-signals/internal/config"
	"github.com/lonexd3vil/meliora-signals/internal/httpx"
	"github.com/lonexd3vil/meliora-signals/internal/ingest"
	"github.com/lonexd3vil/meliora-signals/internal/model"
	"github.com/lonexd3vil/meliora-signals/internal/sink"
)

// Server holds the ingest dependencies.
type Server struct {
	cfg     config.Config
	buffer  *ingest.Buffer
	sink    sink.Sink
	log     *slog.Logger
	metrics *ingest.Metrics
	version string
	started time.Time
}

// New builds the HTTP handler.
func New(cfg config.Config, buffer *ingest.Buffer, destination sink.Sink,
	log *slog.Logger, metrics *ingest.Metrics, version string) http.Handler {
	server := &Server{
		cfg:     cfg,
		buffer:  buffer,
		sink:    destination,
		log:     log,
		metrics: metrics,
		version: version,
		started: time.Now().UTC(),
	}
	return server.routes()
}

func (s *Server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.health)
	mux.HandleFunc("GET /readyz", s.ready)
	mux.HandleFunc("GET /metrics", s.metricsText)
	mux.Handle("POST /v1/events", s.authed(http.HandlerFunc(s.events)))

	var handler http.Handler = mux
	handler = httpx.Timeout(15*time.Second, handler)
	handler = httpx.AccessLog(s.log, handler)
	handler = httpx.Recover(s.log, handler)
	handler = httpx.WithRequestID(handler)
	return handler
}

// authed checks one of SIGNALS_INGEST_TOKENS. A token names a deployment, not a
// user: telemetry is not allowed to require an account, because a fresh install
// that has never signed in still has crashes worth seeing.
func (s *Server) authed(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		header := strings.TrimSpace(r.Header.Get("Authorization"))
		token, ok := strings.CutPrefix(header, "Bearer ")
		token = strings.TrimSpace(token)
		if !ok || token == "" {
			httpx.WriteError(w, r, http.StatusUnauthorized, "unauthorized", "an ingest token is required")
			return
		}
		for _, candidate := range s.cfg.IngestTokens {
			if subtle.ConstantTimeCompare([]byte(token), []byte(candidate)) == 1 {
				next.ServeHTTP(w, r)
				return
			}
		}
		httpx.WriteError(w, r, http.StatusUnauthorized, "unauthorized", "that ingest token is not valid")
	})
}

func (s *Server) health(w http.ResponseWriter, _ *http.Request) {
	httpx.JSON(w, http.StatusOK, map[string]any{
		"status":         "ok",
		"service":        "meliora-signals",
		"version":        s.version,
		"env":            s.cfg.Env,
		"sink":           s.sink.Name(),
		"queue_depth":    s.buffer.Depth(),
		"uptime_seconds": int(time.Since(s.started).Seconds()),
	})
}

// ready checks the sink. Ingest without a destination would accept points and
// abandon them, which is worse than refusing.
func (s *Server) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	if err := s.sink.Ping(ctx); err != nil {
		s.log.Error("sink is not ready", "error", err)
		httpx.JSON(w, http.StatusServiceUnavailable, map[string]any{
			"status": "unready", "service": "meliora-signals", "error": "the sink is unreachable",
		})
		return
	}
	httpx.JSON(w, http.StatusOK, map[string]any{"status": "ready", "service": "meliora-signals"})
}

// eventPayload is one point as an app reports it.
type eventPayload struct {
	Name  string          `json:"name"`
	At    string          `json:"at"`
	Value float64         `json:"value"`
	Props json.RawMessage `json:"props"`
}

type batchRequest struct {
	App        string         `json:"app"`
	AppVersion string         `json:"app_version"`
	DeviceID   string         `json:"device_id"`
	SessionID  string         `json:"session_id"`
	Events     []eventPayload `json:"events"`
}

type batchResponse struct {
	Accepted int `json:"accepted"`
	Queued   int `json:"queued"`
}

func (s *Server) events(w http.ResponseWriter, r *http.Request) {
	var request batchRequest
	if !httpx.Decode(w, r, &request, int64(s.cfg.MaxEventBytes)*int64(s.cfg.MaxEventsPerRequest)+4096) {
		return
	}
	if len(request.Events) == 0 {
		httpx.WriteError(w, r, http.StatusBadRequest, "bad_request", "events is required")
		return
	}
	if len(request.Events) > s.cfg.MaxEventsPerRequest {
		httpx.WriteError(w, r, http.StatusBadRequest, "bad_request",
			fmt.Sprintf("at most %d events per request", s.cfg.MaxEventsPerRequest))
		return
	}
	if len(request.App) > 64 || len(request.DeviceID) > 128 || len(request.SessionID) > 128 {
		httpx.WriteError(w, r, http.StatusBadRequest, "bad_request", "app or session fields are too long")
		return
	}

	s.metrics.BatchesReceived.Add(1)
	points := make([]model.Point, 0, len(request.Events))
	rejected := 0
	for _, event := range request.Events {
		point, ok := s.point(request, event)
		if !ok {
			rejected++
			continue
		}
		points = append(points, point)
	}
	s.metrics.EventsReceived.Add(int64(len(request.Events)))
	s.metrics.EventsRejected.Add(int64(rejected))
	if len(points) == 0 {
		httpx.WriteError(w, r, http.StatusBadRequest, "bad_request", "no event in the batch was valid")
		return
	}

	if err := s.buffer.Submit(points); err != nil {
		// Backpressure, not loss: the client should retry with the same batch.
		w.Header().Set("Retry-After", "5")
		httpx.WriteError(w, r, http.StatusTooManyRequests, "queue_full",
			"the telemetry queue is full; retry shortly")
		return
	}
	s.metrics.EventsAccepted.Add(int64(len(points)))
	httpx.JSON(w, http.StatusAccepted, batchResponse{Accepted: len(points), Queued: s.buffer.Depth()})
}

// point maps one event to one Analytics Engine row. The mapping is documented
// in docs/API.md because the SQL that reads it depends on the column order.
func (s *Server) point(batch batchRequest, event eventPayload) (model.Point, bool) {
	name := strings.TrimSpace(event.Name)
	if !validEventName(name) {
		return model.Point{}, false
	}
	at := time.Now().UTC()
	if raw := strings.TrimSpace(event.At); raw != "" {
		parsed, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			return model.Point{}, false
		}
		at = parsed.UTC()
	}
	if len(event.Props) > s.cfg.MaxEventBytes {
		return model.Point{}, false
	}
	props := ""
	if len(event.Props) > 0 {
		if !json.Valid(event.Props) {
			return model.Point{}, false
		}
		props = string(event.Props)
	}
	point := model.Point{
		// Two indexes: the device (for one install's history) and the event
		// name (for aggregate queries). Adding a third multiplies cardinality.
		Indexes: []string{trimmed(batch.DeviceID, 96), name},
		Blobs: []string{
			trimmed(batch.App, 32),
			trimmed(batch.AppVersion, 32),
			name,
			trimmed(batch.DeviceID, 96),
			trimmed(batch.SessionID, 96),
			props,
		},
		Doubles: []float64{float64(at.Unix()), event.Value},
	}
	if !point.Valid() {
		return model.Point{}, false
	}
	return point, true
}

func (s *Server) metricsText(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	lines := []struct {
		name  string
		help  string
		kind  string
		value int64
	}{
		{"signals_batches_received_total", "Batches accepted for validation.", "counter", s.metrics.BatchesReceived.Load()},
		{"signals_events_received_total", "Events seen in request bodies.", "counter", s.metrics.EventsReceived.Load()},
		{"signals_events_accepted_total", "Events queued for delivery.", "counter", s.metrics.EventsAccepted.Load()},
		{"signals_events_rejected_total", "Events refused by validation.", "counter", s.metrics.EventsRejected.Load()},
		{"signals_events_sent_total", "Events delivered to the sink.", "counter", s.metrics.EventsSent.Load()},
		{"signals_events_abandoned_total", "Events a failed batch lost.", "counter", s.metrics.EventsAbandoned.Load()},
		{"signals_batches_failed_total", "Sink batches that failed.", "counter", s.metrics.BatchesFailed.Load()},
		{"signals_queue_depth", "Events waiting in the buffer.", "gauge", int64(s.buffer.Depth())},
	}
	for _, line := range lines {
		fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n%s %d\n",
			line.name, line.help, line.name, line.kind, line.name, line.value)
	}
}

func validEventName(name string) bool {
	if name == "" || len(name) > 64 {
		return false
	}
	for _, ch := range name {
		switch {
		case ch >= 'a' && ch <= 'z', ch >= 'A' && ch <= 'Z', ch >= '0' && ch <= '9':
		case ch == '.', ch == '_', ch == '-':
		default:
			return false
		}
	}
	return true
}

func trimmed(value string, limit int) string {
	value = strings.TrimSpace(value)
	if len(value) <= limit {
		return value
	}
	return value[:limit]
}
