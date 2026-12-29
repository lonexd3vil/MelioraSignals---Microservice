package ingest

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/lonexd3vil/meliora-signals/internal/model"
)

type recordingSink struct {
	mu      sync.Mutex
	points  int
	batches int
	fail    bool
}

func (r *recordingSink) Write(ctx context.Context, points []model.Point) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.fail {
		return errors.New("sink is down")
	}
	r.points += len(points)
	r.batches++
	return nil
}

func (r *recordingSink) Ping(context.Context) error { return nil }

func (r *recordingSink) Name() string { return "recording" }

func sample(n int) []model.Point {
	points := make([]model.Point, n)
	for i := range points {
		points[i] = model.Point{Indexes: []string{"device"}, Blobs: []string{"event"}, Doubles: []float64{1}}
	}
	return points
}

func TestBufferBatchesAndDrains(t *testing.T) {
	destination := &recordingSink{}
	buffer := NewBuffer(destination, 100, 10, time.Hour,
		slog.New(slog.NewTextHandler(io.Discard, nil)), &Metrics{})
	buffer.Start(context.Background())

	if err := buffer.Submit(sample(25)); err != nil {
		t.Fatalf("submit: %v", err)
	}
	if err := buffer.Close(context.Background()); err != nil {
		t.Fatalf("close: %v", err)
	}

	destination.mu.Lock()
	defer destination.mu.Unlock()
	if destination.points != 25 {
		t.Fatalf("delivered %d points, want 25", destination.points)
	}
	if destination.batches < 2 {
		t.Fatalf("batching did not happen: %d batches", destination.batches)
	}
}

// The client is told to send the whole batch again, so nothing of it may stay.
func TestARefusedBatchLeavesNothingBehind(t *testing.T) {
	buffer := NewBuffer(&recordingSink{}, 3, 10, time.Hour, slog.New(slog.NewTextHandler(io.Discard, nil)), &Metrics{})
	buffer.started = true // nothing takes from the queue
	if err := buffer.Submit(sample(5)); !errors.Is(err, ErrQueueFull) || buffer.Depth() != 0 {
		t.Fatalf("submit = %v with %d queued", err, buffer.Depth())
	}
	if err := buffer.Submit(sample(3)); err != nil || buffer.Depth() != 3 {
		t.Fatalf("a batch that fits = %v with %d queued", err, buffer.Depth())
	}
}

func TestFullQueueIsBackpressure(t *testing.T) {
	destination := &recordingSink{}
	// Not started: nothing drains, so the queue fills exactly.
	buffer := NewBuffer(destination, 3, 2, time.Hour,
		slog.New(slog.NewTextHandler(io.Discard, nil)), &Metrics{})
	if err := buffer.Submit(sample(1)); err == nil {
		t.Fatal("submit before start should fail")
	}
	buffer.Start(context.Background())
	defer func() { _ = buffer.Close(context.Background()) }()

	// The flusher may drain concurrently, so fill until refused.
	full := false
	for i := 0; i < 50 && !full; i++ {
		if err := buffer.Submit(sample(3)); errors.Is(err, ErrQueueFull) {
			full = true
		}
	}
	if !full {
		t.Fatal("the queue never reported being full")
	}
}

func TestAbandonedBatchIsCounted(t *testing.T) {
	destination := &recordingSink{fail: true}
	metrics := &Metrics{}
	buffer := NewBuffer(destination, 100, 2, time.Hour,
		slog.New(slog.NewTextHandler(io.Discard, nil)), metrics)
	buffer.Start(context.Background())
	_ = buffer.Submit(sample(2))
	// Give the flusher a moment to take the batch and fail it.
	time.Sleep(50 * time.Millisecond)
	_ = buffer.Close(context.Background())

	if metrics.EventsAbandoned.Load() == 0 {
		t.Fatal("a failed batch was not counted as abandoned")
	}
	if metrics.BatchesFailed.Load() == 0 {
		t.Fatal("a failed batch was not counted")
	}
}
