// Package sink is where Meliora Signals' points end up.
//
// The production sink is a Cloudflare Worker: Analytics Engine can only be
// written through a Worker binding, so the Go service batches and signs, and the
// Worker writes the data points and enqueues jobs. Keeping that in one small
// Worker means the Go code has no Cloudflare credentials at all.
package sink

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/lonexd3vil/meliora-signals/internal/model"
)

// Sink receives points.
type Sink interface {
	// Write sends one batch. It returns an error only when the batch was not
	// accepted; a partial acceptance is a bug in the sink, not a state.
	Write(ctx context.Context, points []model.Point) error
	// Ping proves the destination is reachable.
	Ping(ctx context.Context) error
	// Name is the sink for logs and /healthz.
	Name() string
}

// Log writes counts to a logger. Development only: it proves the pipeline
// without pretending to store anything.
type Log struct {
	Logger interface {
		Info(msg string, args ...any)
	}
}

// Name implements Sink.
func (l Log) Name() string { return "log" }

// Ping implements Sink.
func (l Log) Ping(context.Context) error { return nil }

// Write implements Sink.
func (l Log) Write(_ context.Context, points []model.Point) error {
	if l.Logger != nil {
		l.Logger.Info("signals batch", "points", len(points))
	}
	return nil
}

// Worker sends signed batches to the Cloudflare Worker in this repository.
type Worker struct {
	url      string
	health   string
	secret   string
	client   *http.Client
	attempts int
	backoff  time.Duration
}

// NewWorker builds the production sink.
func NewWorker(endpoint, secret string, attempts int, timeout time.Duration) *Worker {
	health := endpoint
	if parsed := strings.TrimSuffix(endpoint, "/ingest"); parsed != endpoint {
		health = parsed + "/healthz"
	}
	return &Worker{
		url:      endpoint,
		health:   health,
		secret:   secret,
		client:   &http.Client{Timeout: timeout},
		attempts: attempts,
		backoff:  250 * time.Millisecond,
	}
}

// Name implements Sink.
func (w *Worker) Name() string { return "worker" }

// Ping asks the Worker's health route.
func (w *Worker) Ping(ctx context.Context) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, w.health, nil)
	if err != nil {
		return err
	}
	response, err := w.client.Do(request)
	if err != nil {
		return fmt.Errorf("the sink is unreachable: %w", err)
	}
	defer response.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 1024))
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("the sink answered HTTP %d", response.StatusCode)
	}
	return nil
}

// Write signs and posts one batch, retrying with exponential backoff. A 4xx is
// final (the batch is wrong); a 5xx or a network error is worth another try.
func (w *Worker) Write(ctx context.Context, points []model.Point) error {
	if len(points) == 0 {
		return nil
	}
	body, err := json.Marshal(map[string]any{"points": points})
	if err != nil {
		return err
	}
	var last error
	delay := w.backoff
	for attempt := 1; attempt <= w.attempts; attempt++ {
		err := w.post(ctx, body)
		if err == nil {
			return nil
		}
		last = err
		if errors.Is(err, errPermanent) {
			return err
		}
		if attempt == w.attempts {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
		delay *= 2
	}
	return last
}

// errPermanent marks an answer that retrying cannot fix.
var errPermanent = errors.New("permanent rejection")

func (w *Worker) post(ctx context.Context, body []byte) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, w.url, strings.NewReader(string(body)))
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set(SignatureHeader, sign(w.secret, time.Now(), "/ingest", body))
	request.Header.Set(TimestampHeader, strconv.FormatInt(time.Now().Unix(), 10))

	response, err := w.client.Do(request)
	if err != nil {
		return fmt.Errorf("sink request failed: %w", err)
	}
	defer response.Body.Close()
	answer, _ := io.ReadAll(io.LimitReader(response.Body, 4096))
	switch {
	case response.StatusCode >= 200 && response.StatusCode < 300:
		return nil
	case response.StatusCode >= 400 && response.StatusCode < 500 && response.StatusCode != http.StatusTooManyRequests:
		return fmt.Errorf("%w: the sink answered HTTP %d: %s", errPermanent,
			response.StatusCode, strings.TrimSpace(string(answer)))
	default:
		return fmt.Errorf("the sink answered HTTP %d: %s", response.StatusCode,
			strings.TrimSpace(string(answer)))
	}
}

// Headers the Worker verifies. The names match the rest of Meliora's internal
// calls so one helper signs all of them.
const (
	TimestampHeader = "X-Meliora-Timestamp"
	SignatureHeader = "X-Meliora-Signature"
)

// sign is the canonical string used across the microservices:
//
//	<unix seconds>\nPOST\n<path>\n<sha256 hex of body>
func sign(secret string, ts time.Time, path string, body []byte) string {
	sum := sha256.Sum256(body)
	canonical := strconv.FormatInt(ts.Unix(), 10) + "\nPOST\n" + path + "\n" + hex.EncodeToString(sum[:])
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(canonical))
	return hex.EncodeToString(mac.Sum(nil))
}
