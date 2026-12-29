package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lonexd3vil/meliora-signals/internal/api"
	"github.com/lonexd3vil/meliora-signals/internal/config"
	"github.com/lonexd3vil/meliora-signals/internal/ingest"
	"github.com/lonexd3vil/meliora-signals/internal/model"
)

const token = "ingest-token"

type captureSink struct {
	points []model.Point
}

func (c *captureSink) Write(ctx context.Context, points []model.Point) error {
	c.points = append(c.points, points...)
	return nil
}

func (c *captureSink) Ping(context.Context) error { return nil }

func (c *captureSink) Name() string { return "capture" }

type harness struct {
	handler http.Handler
	buffer  *ingest.Buffer
	sink    *captureSink
	metrics *ingest.Metrics
}

func newHarness(t *testing.T) harness {
	t.Helper()
	cfg := config.Config{
		Env:                 "development",
		IngestTokens:        []string{token},
		Sink:                config.SinkLog,
		QueueSize:           100,
		BatchSize:           1000, // flush explicitly in the test
		FlushInterval:       time.Hour,
		MaxEventsPerRequest: 100,
		MaxEventBytes:       4096,
		MaxAttempts:         1,
		RequestTimeout:      time.Second,
	}
	destination := &captureSink{}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	metrics := &ingest.Metrics{}
	buffer := ingest.NewBuffer(destination, cfg.QueueSize, cfg.BatchSize, cfg.FlushInterval, logger, metrics)
	buffer.Start(context.Background())
	t.Cleanup(func() { _ = buffer.Close(context.Background()) })
	return harness{
		handler: api.New(cfg, buffer, destination, logger, metrics, "test"),
		buffer:  buffer,
		sink:    destination,
		metrics: metrics,
	}
}

func post(t *testing.T, h http.Handler, path string, payload any, bearer string) (int, []byte) {
	t.Helper()
	encoded, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	request := httptest.NewRequest("POST", "http://signals.local"+path, bytes.NewReader(encoded))
	if bearer != "" {
		request.Header.Set("Authorization", "Bearer "+bearer)
	}
	request.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	h.ServeHTTP(recorder, request)
	return recorder.Code, recorder.Body.Bytes()
}

func TestIngestRequiresToken(t *testing.T) {
	h := newHarness(t)
	payload := map[string]any{"events": []map[string]any{{"name": "app.launch"}}}
	if status, _ := post(t, h.handler, "/v1/events", payload, ""); status != http.StatusUnauthorized {
		t.Fatalf("unsigned status %d", status)
	}
	if status, _ := post(t, h.handler, "/v1/events", payload, "wrong"); status != http.StatusUnauthorized {
		t.Fatalf("wrong token status %d", status)
	}
}

func TestIngestAcceptsAndFlushes(t *testing.T) {
	h := newHarness(t)
	payload := map[string]any{
		"app":         "desktop",
		"app_version": "1.0.43",
		"device_id":   "device-1",
		"session_id":  "session-1",
		"events": []map[string]any{
			{"name": "turn.completed", "value": 2, "props": map[string]any{"model": "fast"}},
			{"name": "panel.opened"},
		},
	}
	status, body := post(t, h.handler, "/v1/events", payload, token)
	if status != http.StatusAccepted {
		t.Fatalf("status %d: %s", status, body)
	}
	var response struct {
		Accepted int `json:"accepted"`
	}
	if err := json.Unmarshal(body, &response); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if response.Accepted != 2 {
		t.Fatalf("accepted %d, want 2", response.Accepted)
	}
	if h.metrics.EventsAccepted.Load() != 2 {
		t.Fatalf("accepted counter %d", h.metrics.EventsAccepted.Load())
	}

	if err := h.buffer.Close(context.Background()); err != nil {
		t.Fatalf("close: %v", err)
	}
	if len(h.sink.points) != 2 {
		t.Fatalf("sink received %d points", len(h.sink.points))
	}
	first := h.sink.points[0]
	if len(first.Indexes) != 1 || first.Blobs[2] != "turn.completed" {
		t.Fatalf("indexes %v", first.Indexes)
	}
	if first.Blobs[0] != "desktop" || first.Blobs[5] == "" {
		t.Fatalf("blobs %v", first.Blobs)
	}
	if len(first.Doubles) != 2 || first.Doubles[1] != 2 {
		t.Fatalf("doubles %v", first.Doubles)
	}
}

func TestInvalidEventsAreRejected(t *testing.T) {
	h := newHarness(t)
	payload := map[string]any{"events": []map[string]any{
		{"name": "has a space"},
		{"name": "bad.timestamp", "at": "yesterday"},
		{"name": "good.event"},
	}}
	status, body := post(t, h.handler, "/v1/events", payload, token)
	if status != http.StatusAccepted {
		t.Fatalf("status %d: %s", status, body)
	}
	var response struct {
		Accepted int `json:"accepted"`
	}
	_ = json.Unmarshal(body, &response)
	if response.Accepted != 1 {
		t.Fatalf("accepted %d, want 1", response.Accepted)
	}
	if h.metrics.EventsRejected.Load() != 2 {
		t.Fatalf("rejected counter %d", h.metrics.EventsRejected.Load())
	}
}

func TestTooManyEventsIsRefused(t *testing.T) {
	h := newHarness(t)
	events := make([]map[string]any, 101)
	for i := range events {
		events[i] = map[string]any{"name": "app.launch"}
	}
	status, _ := post(t, h.handler, "/v1/events", map[string]any{"events": events}, token)
	if status != http.StatusBadRequest {
		t.Fatalf("status %d", status)
	}
}

func TestHealthAndMetrics(t *testing.T) {
	h := newHarness(t)
	for _, path := range []string{"/healthz", "/readyz"} {
		request := httptest.NewRequest("GET", "http://signals.local"+path, nil)
		recorder := httptest.NewRecorder()
		h.handler.ServeHTTP(recorder, request)
		if recorder.Code != http.StatusOK {
			t.Fatalf("%s status %d", path, recorder.Code)
		}
	}
	request := httptest.NewRequest("GET", "http://signals.local/metrics", nil)
	recorder := httptest.NewRecorder()
	h.handler.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusOK {
		t.Fatalf("metrics status %d", recorder.Code)
	}
	if !strings.Contains(recorder.Body.String(), "signals_queue_depth") {
		t.Fatalf("metrics body: %s", recorder.Body.String())
	}
}
