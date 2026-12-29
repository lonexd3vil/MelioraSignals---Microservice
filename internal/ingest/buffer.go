// Package ingest batches telemetry points on the way to the sink.
//
// The shape is chosen for the quota that matters: Analytics Engine is charged
// per data point, Queues per operation. Batching 50 points into one signed call
// keeps the Worker and queue counts low, and the buffer is bounded so a sink
// outage becomes backpressure (429) rather than unbounded memory.
package ingest

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lonexd3vil/meliora-signals/internal/model"
	"github.com/lonexd3vil/meliora-signals/internal/sink"
)

// ErrQueueFull means the buffer is at its ceiling. The caller answers 429; it
// must not silently drop, because a dropped point is invisible forever.
var ErrQueueFull = errors.New("the ingest queue is full")

// Metrics are the counters /metrics exposes.
type Metrics struct {
	BatchesReceived atomic.Int64
	EventsReceived  atomic.Int64
	EventsAccepted  atomic.Int64
	EventsRejected  atomic.Int64
	EventsSent      atomic.Int64
	EventsAbandoned atomic.Int64
	BatchesFailed   atomic.Int64
}

// Buffer batches points and hands them to a sink.
type Buffer struct {
	sink     sink.Sink
	queue    chan model.Point
	batch    int
	interval time.Duration
	log      *slog.Logger
	metrics  *Metrics

	cancel    context.CancelFunc
	done      chan struct{}
	startOnce sync.Once
	closeOnce sync.Once
	started   bool
	mu        sync.Mutex
}

// NewBuffer builds a buffer. Start must be called before Submit.
func NewBuffer(destination sink.Sink, queueSize, batch int, interval time.Duration,
	log *slog.Logger, metrics *Metrics) *Buffer {
	return &Buffer{
		sink:     destination,
		queue:    make(chan model.Point, queueSize),
		batch:    batch,
		interval: interval,
		log:      log,
		metrics:  metrics,
		done:     make(chan struct{}),
	}
}

// Start runs the flusher. It is safe to call once.
func (b *Buffer) Start(parent context.Context) {
	b.startOnce.Do(func() {
		ctx, cancel := context.WithCancel(parent)
		b.mu.Lock()
		b.cancel = cancel
		b.started = true
		b.mu.Unlock()
		go b.run(ctx)
	})
}

// Submit queues all points or none. It never blocks: a full queue is an error
// the HTTP layer turns into a retryable 429, and the client then sends the whole
// batch again, so a part that stayed would be counted twice.
func (b *Buffer) Submit(points []model.Point) error {
	// Held while queueing. Only Submit adds, so the room it sees cannot shrink.
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.started {
		return errors.New("the ingest buffer is not running")
	}
	if cap(b.queue)-len(b.queue) < len(points) {
		return ErrQueueFull
	}
	for _, point := range points {
		b.queue <- point
	}
	return nil
}

// Depth is the number of points waiting to be flushed.
func (b *Buffer) Depth() int { return len(b.queue) }

// Close stops the flusher and makes one last attempt to send what is queued.
func (b *Buffer) Close(ctx context.Context) error {
	b.mu.Lock()
	cancel := b.cancel
	b.mu.Unlock()
	if cancel == nil {
		return nil
	}
	b.closeOnce.Do(func() {
		cancel()
		<-b.done
	})
	// Drain whatever the flusher left behind, bounded by ctx.
	var failed error
	for batch := range slices.Chunk(b.drain(), max(b.batch, 1)) {
		if err := b.sink.Write(ctx, batch); err != nil {
			b.metrics.BatchesFailed.Add(1)
			b.metrics.EventsAbandoned.Add(int64(len(batch)))
			failed = err
			continue
		}
		b.metrics.EventsSent.Add(int64(len(batch)))
	}
	return failed
}

func (b *Buffer) run(ctx context.Context) {
	defer close(b.done)
	ticker := time.NewTicker(b.interval)
	defer ticker.Stop()

	pending := make([]model.Point, 0, b.batch)
	flush := func(sendCtx context.Context) {
		if len(pending) == 0 {
			return
		}
		batch := make([]model.Point, len(pending))
		copy(batch, pending)
		pending = pending[:0]
		if err := b.sink.Write(sendCtx, batch); err != nil {
			// The sink refused. Points are abandoned and counted, not
			// retried forever: one batch must not become a memory leak, and
			// the counters are how an operator sees it happening.
			b.metrics.BatchesFailed.Add(1)
			b.metrics.EventsAbandoned.Add(int64(len(batch)))
			b.log.Error("could not deliver a signals batch", "points", len(batch), "error", err)
			return
		}
		b.metrics.EventsSent.Add(int64(len(batch)))
	}

	for {
		select {
		case <-ctx.Done():
			// The caller's context is already cancelled; the last batch gets
			// its own short deadline so a shutdown does not throw away what
			// the service said it accepted.
			lastCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			flush(lastCtx)
			cancel()
			return
		case point := <-b.queue:
			pending = append(pending, point)
			if len(pending) >= b.batch {
				flush(ctx)
			}
		case <-ticker.C:
			flush(ctx)
		}
	}
}

func (b *Buffer) drain() []model.Point {
	out := make([]model.Point, 0, len(b.queue))
	for {
		select {
		case point := <-b.queue:
			out = append(out, point)
		default:
			return out
		}
	}
}
