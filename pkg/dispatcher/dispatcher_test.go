package dispatcher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock(start time.Time) *fakeClock {
	return &fakeClock{now: start}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func TestIdempotentConcurrentSubmit(t *testing.T) {
	d := New(nil, Config{DefaultLeaseTTL: 5 * time.Second})
	defer d.Shutdown(context.Background())

	const goroutines = 64
	ids := make(chan string, goroutines)
	var created atomic.Int32
	var deduped atomic.Int32

	var wg sync.WaitGroup
	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			res, err := d.Submit(SubmitRequest{
				Type:           "probe.scan",
				Payload:        json.RawMessage(`{"target":"10.0.0.1"}`),
				IdempotencyKey: "scan-2026-batch-1",
			})
			if err != nil {
				t.Errorf("unexpected submit error: %v", err)
				return
			}
			ids <- res.Task.ID
			if res.Deduplicated {
				deduped.Add(1)
			} else {
				created.Add(1)
			}
		}()
	}
	wg.Wait()
	close(ids)

	var firstID string
	for id := range ids {
		if firstID == "" {
			firstID = id
		} else if id != firstID {
			t.Fatalf("expected all concurrent idempotent submits to share ID %s, got %s", firstID, id)
		}
	}

	if got := created.Load(); got != 1 {
		t.Fatalf("expected exactly 1 creation, got %d", got)
	}
	if got := deduped.Load(); got != goroutines-1 {
		t.Fatalf("expected %d deduplicated hits, got %d", goroutines-1, got)
	}
}

func TestFencingTokenPreventsSplitBrainCommit(t *testing.T) {
	clk := newFakeClock(time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC))
	d := New(nil, Config{
		DefaultLeaseTTL:    10 * time.Second,
		DefaultMaxAttempts: 3,
		Clock:              clk.Now,
	})
	defer d.Shutdown(context.Background())

	sub, err := d.Submit(SubmitRequest{
		Type:    "billing.charge",
		Payload: json.RawMessage(`{"order_id":"ord_991"}`),
	})
	if err != nil {
		t.Fatalf("submit failed: %v", err)
	}

	// Worker A acquires the task with fencing token 1.
	leaseA, ok, err := d.Acquire("worker-a", 10*time.Second)
	if err != nil || !ok {
		t.Fatalf("worker-a acquire failed: ok=%v err=%v", ok, err)
	}
	if leaseA.FencingToken != 1 || leaseA.Attempt != 1 {
		t.Fatalf("unexpected leaseA: %+v", leaseA)
	}

	// Simulate GC pause / network partition on Worker A past lease expiry.
	clk.Advance(15 * time.Second)

	// Before reaping, Worker A cannot renew or ack an expired lease.
	if _, err := d.Renew(sub.Task.ID, "worker-a", leaseA.FencingToken, 10*time.Second); !errors.Is(err, ErrLeaseExpired) {
		t.Fatalf("expected ErrLeaseExpired on stale renew, got %v", err)
	}

	// Reaper reclaims the expired lease and requeues the task.
	requeued, dead := d.ReapNow()
	if requeued != 1 || dead != 0 {
		t.Fatalf("expected 1 requeued and 0 dead, got requeued=%d dead=%d", requeued, dead)
	}

	// Worker B acquires the requeued task with a strictly higher fencing token.
	leaseB, ok, err := d.Acquire("worker-b", 10*time.Second)
	if err != nil || !ok {
		t.Fatalf("worker-b acquire failed: ok=%v err=%v", ok, err)
	}
	if leaseB.FencingToken <= leaseA.FencingToken || leaseB.Attempt != 2 {
		t.Fatalf("expected higher fencing token and attempt=2, got %+v", leaseB)
	}

	// Worker A wakes up and attempts to commit with its stale fencing token -> MUST fail.
	if _, err := d.Ack(sub.Task.ID, "worker-a", leaseA.FencingToken, []byte(`{"stale":true}`)); !errors.Is(err, ErrStaleFencingToken) {
		t.Fatalf("expected ErrStaleFencingToken for worker-a ack, got %v", err)
	}

	// Worker B renews and commits cleanly.
	if _, err := d.Renew(sub.Task.ID, "worker-b", leaseB.FencingToken, 10*time.Second); err != nil {
		t.Fatalf("worker-b renew failed: %v", err)
	}
	doneTask, err := d.Ack(sub.Task.ID, "worker-b", leaseB.FencingToken, []byte(`{"charged":true}`))
	if err != nil {
		t.Fatalf("worker-b ack failed: %v", err)
	}
	if doneTask.Status != StatusSucceeded {
		t.Fatalf("expected succeeded status, got %s", doneTask.Status)
	}

	metrics := d.Metrics()
	if metrics.FencingRejects != 2 || metrics.Reaped != 1 || metrics.Succeeded != 1 {
		t.Fatalf("unexpected metrics: %+v", metrics)
	}
}

func TestDeadLetterAfterMaxAttempts(t *testing.T) {
	clk := newFakeClock(time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC))
	d := New(nil, Config{
		DefaultLeaseTTL: 5 * time.Second,
		Clock:           clk.Now,
	})
	defer d.Shutdown(context.Background())

	sub, err := d.Submit(SubmitRequest{Type: "webhook.deliver", MaxAttempts: 2})
	if err != nil {
		t.Fatalf("submit failed: %v", err)
	}

	// Attempt 1 fails with retryable Nack -> requeued.
	l1, ok, _ := d.Acquire("w1", 5*time.Second)
	if !ok {
		t.Fatal("expected lease 1")
	}
	t1, err := d.Nack(l1.TaskID, "w1", l1.FencingToken, "upstream 502", true)
	if err != nil || t1.Status != StatusPending {
		t.Fatalf("expected requeued pending task, got status=%s err=%v", t1.Status, err)
	}

	// Attempt 2 expires without ack -> dead-lettered by reaper.
	_, ok, _ = d.Acquire("w2", 5*time.Second)
	if !ok {
		t.Fatal("expected lease 2")
	}
	clk.Advance(6 * time.Second)
	requeued, dead := d.ReapNow()
	if requeued != 0 || dead != 1 {
		t.Fatalf("expected 0 requeued and 1 dead, got requeued=%d dead=%d", requeued, dead)
	}

	got, err := d.Get(sub.Task.ID)
	if err != nil || got.Status != StatusDead {
		t.Fatalf("expected dead status, got status=%s err=%v", got.Status, err)
	}
}

func TestBackpressureQueueFull(t *testing.T) {
	d := New(nil, Config{MaxQueueSize: 2})
	defer d.Shutdown(context.Background())

	for i := 0; i < 2; i++ {
		if _, err := d.Submit(SubmitRequest{Type: "job"}); err != nil {
			t.Fatalf("submit %d failed: %v", i, err)
		}
	}
	if _, err := d.Submit(SubmitRequest{Type: "job"}); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("expected ErrQueueFull, got %v", err)
	}
	if d.Metrics().QueueFullRejects != 1 {
		t.Fatalf("expected QueueFullRejects=1, got %d", d.Metrics().QueueFullRejects)
	}
}

func TestHighConcurrencyStress(t *testing.T) {
	d := New(nil, Config{
		DefaultLeaseTTL: 500 * time.Millisecond,
		ReapInterval:    20 * time.Millisecond,
		MaxQueueSize:    5000,
	})
	defer d.Shutdown(context.Background())

	const totalTasks = 400
	var produced atomic.Int64
	var completed atomic.Int64

	// Start producers.
	var prodWG sync.WaitGroup
	for p := 0; p < 8; p++ {
		prodWG.Add(1)
		go func(pid int) {
			defer prodWG.Done()
			for i := 0; i < totalTasks/8; i++ {
				key := fmt.Sprintf("p%d-t%d", pid, i)
				res, err := d.Submit(SubmitRequest{
					Type:           "index.doc",
					IdempotencyKey: key,
				})
				if err != nil {
					t.Errorf("submit error: %v", err)
					return
				}
				if !res.Deduplicated {
					produced.Add(1)
				}
			}
		}(p)
	}

	// Start concurrent workers.
	doneCh := make(chan struct{})
	var workWG sync.WaitGroup
	for w := 0; w < 12; w++ {
		workWG.Add(1)
		go func(wid int) {
			defer workWG.Done()
			workerID := fmt.Sprintf("worker-%d", wid)
			for {
				lease, ok, err := d.Acquire(workerID, 200*time.Millisecond)
				if err != nil {
					return
				}
				if !ok {
					select {
					case <-doneCh:
						return
					default:
						time.Sleep(time.Millisecond)
						continue
					}
				}
				if _, err := d.Ack(lease.TaskID, workerID, lease.FencingToken, []byte(`{"ok":true}`)); err != nil {
					t.Errorf("ack failed: %v", err)
					continue
				}
				if completed.Add(1) == totalTasks {
					close(doneCh)
					return
				}
			}
		}(w)
	}

	prodWG.Wait()
	workWG.Wait()

	if produced.Load() != totalTasks || completed.Load() != totalTasks {
		t.Fatalf("expected %d produced & completed, got produced=%d completed=%d", totalTasks, produced.Load(), completed.Load())
	}
	m := d.Metrics()
	if m.PendingDepth != 0 || m.ActiveLeases != 0 || m.Succeeded != totalTasks {
		t.Fatalf("unexpected final metrics: %+v", m)
	}
}

func BenchmarkSubmitAndAcquire(b *testing.B) {
	d := New(nil, Config{MaxQueueSize: b.N + 1024})
	defer d.Shutdown(context.Background())

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := d.Submit(SubmitRequest{Type: "bench.job"}); err != nil {
			b.Fatal(err)
		}
		lease, ok, err := d.Acquire("bench-worker", 30*time.Second)
		if err != nil || !ok {
			b.Fatalf("acquire failed: ok=%v err=%v", ok, err)
		}
		if _, err := d.Ack(lease.TaskID, "bench-worker", lease.FencingToken, nil); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkConcurrentIdempotentSubmit(b *testing.B) {
	d := New(nil, Config{MaxQueueSize: 100000})
	defer d.Shutdown(context.Background())

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, err := d.Submit(SubmitRequest{
				Type:           "bench.idem",
				IdempotencyKey: "hot-key-01",
			})
			if err != nil {
				b.Error(err)
			}
		}
	})
}
