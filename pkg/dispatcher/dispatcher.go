package dispatcher

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// Config configures the Dispatcher lifecycle, lease defaults, and background zombie reaper.
type Config struct {
	DefaultLeaseTTL    time.Duration
	ReapInterval       time.Duration
	MaxQueueSize       int
	DefaultMaxAttempts int
	Clock              func() time.Time
}

// Dispatcher coordinates task submission, lease fencing, zombie-lease recovery,
// metrics accounting, and graceful shutdown.
type Dispatcher struct {
	store           Store
	defaultLeaseTTL time.Duration
	clock           func() time.Time

	closed atomic.Bool
	cancel context.CancelFunc
	wg     sync.WaitGroup

	submitted        atomic.Uint64
	idempotentHits   atomic.Uint64
	leased           atomic.Uint64
	renewed          atomic.Uint64
	succeeded        atomic.Uint64
	failed           atomic.Uint64
	deadLettered     atomic.Uint64
	reaped           atomic.Uint64
	fencingRejects   atomic.Uint64
	queueFullRejects atomic.Uint64
}

// New constructs a Dispatcher with the provided Store (or MemoryStore if nil) and starts
// the background lease reaper if ReapInterval > 0.
func New(store Store, cfg Config) *Dispatcher {
	if store == nil {
		store = NewMemoryStore(cfg.MaxQueueSize, cfg.DefaultMaxAttempts)
	}
	if cfg.DefaultLeaseTTL <= 0 {
		cfg.DefaultLeaseTTL = 30 * time.Second
	}
	if cfg.Clock == nil {
		cfg.Clock = time.Now
	}

	ctx, cancel := context.WithCancel(context.Background())
	d := &Dispatcher{
		store:           store,
		defaultLeaseTTL: cfg.DefaultLeaseTTL,
		clock:           cfg.Clock,
		cancel:          cancel,
	}

	if cfg.ReapInterval > 0 {
		d.wg.Add(1)
		go d.reapLoop(ctx, cfg.ReapInterval)
	}

	return d
}

func (d *Dispatcher) reapLoop(ctx context.Context, interval time.Duration) {
	defer d.wg.Done()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			d.ReapNow()
		}
	}
}

// ReapNow triggers an immediate expired-lease sweep. Useful both for background ticks and deterministic tests.
func (d *Dispatcher) ReapNow() (requeued int, dead int) {
	requeued, dead = d.store.ReapExpired(d.clock())
	if requeued > 0 {
		d.reaped.Add(uint64(requeued))
	}
	if dead > 0 {
		d.reaped.Add(uint64(dead))
		d.deadLettered.Add(uint64(dead))
	}
	return requeued, dead
}

// Submit enqueues a task with optional idempotency deduplication.
func (d *Dispatcher) Submit(req SubmitRequest) (SubmitResult, error) {
	if d.closed.Load() {
		return SubmitResult{}, ErrClosed
	}

	task, dedup, err := d.store.Submit(req, d.clock())
	if err != nil {
		if errors.Is(err, ErrQueueFull) {
			d.queueFullRejects.Add(1)
		}
		return SubmitResult{}, err
	}

	if dedup {
		d.idempotentHits.Add(1)
	} else {
		d.submitted.Add(1)
	}

	return SubmitResult{Task: task, Deduplicated: dedup}, nil
}

// Get retrieves the current state of a task by ID.
func (d *Dispatcher) Get(id string) (Task, error) {
	return d.store.Get(id)
}

// Acquire claims a single pending task for workerID with a time-bounded lease.
// Returns (Lease, false, nil) when no pending tasks are available.
func (d *Dispatcher) Acquire(workerID string, ttl time.Duration) (Lease, bool, error) {
	if d.closed.Load() {
		return Lease{}, false, ErrClosed
	}
	if ttl <= 0 {
		ttl = d.defaultLeaseTTL
	}

	lease, ok, err := d.store.Acquire(workerID, ttl, d.clock())
	if err != nil {
		return Lease{}, false, err
	}
	if ok {
		d.leased.Add(1)
	}
	return lease, ok, nil
}

// Renew extends an active lease if the caller presents the matching fencing token before expiry.
func (d *Dispatcher) Renew(taskID, workerID string, fencingToken uint64, ttl time.Duration) (Lease, error) {
	if d.closed.Load() {
		return Lease{}, ErrClosed
	}
	if ttl <= 0 {
		ttl = d.defaultLeaseTTL
	}

	lease, err := d.store.Renew(taskID, workerID, fencingToken, ttl, d.clock())
	if err != nil {
		if errors.Is(err, ErrStaleFencingToken) || errors.Is(err, ErrLeaseExpired) {
			d.fencingRejects.Add(1)
		}
		return Lease{}, err
	}
	d.renewed.Add(1)
	return lease, nil
}

// Ack marks a leased task as succeeded. Stale workers with outdated fencing tokens are rejected.
func (d *Dispatcher) Ack(taskID, workerID string, fencingToken uint64, result []byte) (Task, error) {
	if d.closed.Load() {
		return Task{}, ErrClosed
	}

	task, err := d.store.Ack(taskID, workerID, fencingToken, result, d.clock())
	if err != nil {
		if errors.Is(err, ErrStaleFencingToken) || errors.Is(err, ErrLeaseExpired) {
			d.fencingRejects.Add(1)
		}
		return Task{}, err
	}
	d.succeeded.Add(1)
	return task, nil
}

// Nack marks a leased task as failed and either requeues it or moves it to dead-letter.
func (d *Dispatcher) Nack(taskID, workerID string, fencingToken uint64, reason string, retryable bool) (Task, error) {
	if d.closed.Load() {
		return Task{}, ErrClosed
	}

	task, err := d.store.Nack(taskID, workerID, fencingToken, reason, retryable, d.clock())
	if err != nil {
		if errors.Is(err, ErrStaleFencingToken) || errors.Is(err, ErrLeaseExpired) {
			d.fencingRejects.Add(1)
		}
		return Task{}, err
	}

	switch task.Status {
	case StatusFailed:
		d.failed.Add(1)
	case StatusDead:
		d.deadLettered.Add(1)
	}
	return task, nil
}

// Metrics returns a lock-free snapshot of dispatcher counters combined with store depths.
func (d *Dispatcher) Metrics() MetricsSnapshot {
	pending, active, total := d.store.Stats()
	return MetricsSnapshot{
		Submitted:        d.submitted.Load(),
		IdempotentHits:   d.idempotentHits.Load(),
		Leased:           d.leased.Load(),
		Renewed:          d.renewed.Load(),
		Succeeded:        d.succeeded.Load(),
		Failed:           d.failed.Load(),
		DeadLettered:     d.deadLettered.Load(),
		Reaped:           d.reaped.Load(),
		FencingRejects:   d.fencingRejects.Load(),
		QueueFullRejects: d.queueFullRejects.Load(),
		PendingDepth:     pending,
		ActiveLeases:     active,
		TotalTasks:       total,
	}
}

// Shutdown stops new mutations and waits for the background reaper goroutine to exit.
func (d *Dispatcher) Shutdown(ctx context.Context) error {
	if d.closed.Swap(true) {
		return nil
	}
	d.cancel()

	done := make(chan struct{})
	go func() {
		d.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
