package dispatcher

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// Store defines the atomic persistence boundary for task state and leases.
// Implementations can swap in etcd, PostgreSQL (SELECT ... FOR UPDATE SKIP LOCKED),
// or Redis Lua scripts without changing dispatcher or HTTP semantics.
type Store interface {
	Submit(req SubmitRequest, now time.Time) (Task, bool, error)
	Get(id string) (Task, error)
	Acquire(workerID string, ttl time.Duration, now time.Time) (Lease, bool, error)
	Renew(taskID, workerID string, fencingToken uint64, ttl time.Duration, now time.Time) (Lease, error)
	Ack(taskID, workerID string, fencingToken uint64, result []byte, now time.Time) (Task, error)
	Nack(taskID, workerID string, fencingToken uint64, reason string, retryable bool, now time.Time) (Task, error)
	ReapExpired(now time.Time) (requeued int, deadLettered int)
	Stats() (pendingDepth int, activeLeases int, totalTasks int)
}

// MemoryStore is a concurrency-safe, zero-dependency in-memory Store implementation
// designed for deterministic testing, benchmarks, and single-node deployments.
type MemoryStore struct {
	mu           sync.RWMutex
	maxQueueSize int
	defaultMax   int
	seq          atomic.Uint64
	fencingSeq   atomic.Uint64

	tasks     map[string]*Task
	idemIndex map[string]string
	pending   []string
	active    map[string]struct{}
}

// NewMemoryStore initializes a bounded in-memory task store.
func NewMemoryStore(maxQueueSize int, defaultMaxAttempts int) *MemoryStore {
	if maxQueueSize <= 0 {
		maxQueueSize = 10000
	}
	if defaultMaxAttempts <= 0 {
		defaultMaxAttempts = 3
	}
	return &MemoryStore{
		maxQueueSize: maxQueueSize,
		defaultMax:   defaultMaxAttempts,
		tasks:        make(map[string]*Task),
		idemIndex:    make(map[string]string),
		pending:      make([]string, 0, min(maxQueueSize, 1024)),
		active:       make(map[string]struct{}),
	}
}

func cloneTask(t *Task) Task {
	cp := *t
	if t.Payload != nil {
		cp.Payload = append([]byte(nil), t.Payload...)
	}
	if t.Result != nil {
		cp.Result = append([]byte(nil), t.Result...)
	}
	if t.LeaseExpiresAt != nil {
		exp := *t.LeaseExpiresAt
		cp.LeaseExpiresAt = &exp
	}
	return cp
}

// Submit atomically deduplicates by IdempotencyKey (if present), enforces queue backpressure,
// and appends the task to the FIFO pending ring.
func (s *MemoryStore) Submit(req SubmitRequest, now time.Time) (Task, bool, error) {
	if req.Type == "" {
		return Task{}, false, fmt.Errorf("%w: type is required", ErrInvalidInput)
	}
	maxAttempts := req.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = s.defaultMax
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if req.IdempotencyKey != "" {
		if existingID, ok := s.idemIndex[req.IdempotencyKey]; ok {
			return cloneTask(s.tasks[existingID]), true, nil
		}
	}

	if len(s.pending) >= s.maxQueueSize {
		return Task{}, false, ErrQueueFull
	}

	id := fmt.Sprintf("tsk_%08d", s.seq.Add(1))
	payload := append([]byte(nil), req.Payload...)
	if len(payload) == 0 {
		payload = []byte("{}")
	}

	task := &Task{
		ID:             id,
		Type:           req.Type,
		Payload:        payload,
		IdempotencyKey: req.IdempotencyKey,
		Status:         StatusPending,
		Attempts:       0,
		MaxAttempts:    maxAttempts,
		CreatedAt:      now,
		UpdatedAt:      now,
	}

	s.tasks[id] = task
	if req.IdempotencyKey != "" {
		s.idemIndex[req.IdempotencyKey] = id
	}
	s.pending = append(s.pending, id)

	return cloneTask(task), false, nil
}

// Get returns a snapshot of the task by ID.
func (s *MemoryStore) Get(id string) (Task, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	task, ok := s.tasks[id]
	if !ok {
		return Task{}, ErrNotFound
	}
	return cloneTask(task), nil
}

// Acquire pops the next pending task and grants a time-bounded lease with a fresh monotonic fencing token.
func (s *MemoryStore) Acquire(workerID string, ttl time.Duration, now time.Time) (Lease, bool, error) {
	if workerID == "" {
		return Lease{}, false, fmt.Errorf("%w: worker_id is required", ErrInvalidInput)
	}
	if ttl <= 0 {
		return Lease{}, false, fmt.Errorf("%w: lease_ttl must be positive", ErrInvalidInput)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	for len(s.pending) > 0 {
		id := s.pending[0]
		s.pending[0] = ""
		s.pending = s.pending[1:]

		task, ok := s.tasks[id]
		if !ok || task.Status != StatusPending {
			continue
		}

		token := s.fencingSeq.Add(1)
		exp := now.Add(ttl)

		task.Status = StatusLeased
		task.Attempts++
		task.LeaseOwner = workerID
		task.FencingToken = token
		task.LeaseExpiresAt = &exp
		task.UpdatedAt = now
		s.active[id] = struct{}{}

		return Lease{
			TaskID:         task.ID,
			Type:           task.Type,
			Payload:        append([]byte(nil), task.Payload...),
			WorkerID:       workerID,
			FencingToken:   token,
			Attempt:        task.Attempts,
			MaxAttempts:    task.MaxAttempts,
			LeaseExpiresAt: exp,
		}, true, nil
	}

	return Lease{}, false, nil
}

func (s *MemoryStore) validateLeaseLocked(task *Task, workerID string, fencingToken uint64, now time.Time) error {
	if task.Status != StatusLeased {
		return ErrInvalidTransition
	}
	if task.LeaseOwner != workerID || task.FencingToken != fencingToken {
		return ErrStaleFencingToken
	}
	if task.LeaseExpiresAt != nil && !now.Before(*task.LeaseExpiresAt) {
		return ErrLeaseExpired
	}
	return nil
}

// Renew extends an active lease only if the caller still owns the current fencing token and the lease has not expired.
func (s *MemoryStore) Renew(taskID, workerID string, fencingToken uint64, ttl time.Duration, now time.Time) (Lease, error) {
	if workerID == "" || fencingToken == 0 || ttl <= 0 {
		return Lease{}, fmt.Errorf("%w: worker_id, fencing_token, and positive ttl are required", ErrInvalidInput)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	task, ok := s.tasks[taskID]
	if !ok {
		return Lease{}, ErrNotFound
	}
	if err := s.validateLeaseLocked(task, workerID, fencingToken, now); err != nil {
		return Lease{}, err
	}

	exp := now.Add(ttl)
	task.LeaseExpiresAt = &exp
	task.UpdatedAt = now

	return Lease{
		TaskID:         task.ID,
		Type:           task.Type,
		Payload:        append([]byte(nil), task.Payload...),
		WorkerID:       workerID,
		FencingToken:   task.FencingToken,
		Attempt:        task.Attempts,
		MaxAttempts:    task.MaxAttempts,
		LeaseExpiresAt: exp,
	}, nil
}

// Ack commits a task as succeeded after verifying lease ownership, fencing token equality, and non-expiration.
func (s *MemoryStore) Ack(taskID, workerID string, fencingToken uint64, result []byte, now time.Time) (Task, error) {
	if workerID == "" || fencingToken == 0 {
		return Task{}, fmt.Errorf("%w: worker_id and fencing_token are required", ErrInvalidInput)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	task, ok := s.tasks[taskID]
	if !ok {
		return Task{}, ErrNotFound
	}
	if err := s.validateLeaseLocked(task, workerID, fencingToken, now); err != nil {
		return Task{}, err
	}

	task.Status = StatusSucceeded
	if len(result) > 0 {
		task.Result = append([]byte(nil), result...)
	}
	task.LeaseOwner = ""
	task.LeaseExpiresAt = nil
	task.UpdatedAt = now
	delete(s.active, taskID)

	return cloneTask(task), nil
}

// Nack reports task failure. Retryable failures are requeued until MaxAttempts is exhausted,
// at which point the task transitions into the terminal dead-letter state.
func (s *MemoryStore) Nack(taskID, workerID string, fencingToken uint64, reason string, retryable bool, now time.Time) (Task, error) {
	if workerID == "" || fencingToken == 0 {
		return Task{}, fmt.Errorf("%w: worker_id and fencing_token are required", ErrInvalidInput)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	task, ok := s.tasks[taskID]
	if !ok {
		return Task{}, ErrNotFound
	}
	if err := s.validateLeaseLocked(task, workerID, fencingToken, now); err != nil {
		return Task{}, err
	}

	task.LastError = reason
	task.LeaseOwner = ""
	task.LeaseExpiresAt = nil
	task.UpdatedAt = now
	delete(s.active, taskID)

	if retryable && task.Attempts < task.MaxAttempts {
		task.Status = StatusPending
		s.pending = append(s.pending, task.ID)
	} else if !retryable {
		task.Status = StatusFailed
	} else {
		task.Status = StatusDead
	}

	return cloneTask(task), nil
}

// ReapExpired scans active leases and reclaims any zombie lease whose deadline has passed.
func (s *MemoryStore) ReapExpired(now time.Time) (requeued int, deadLettered int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for id := range s.active {
		task := s.tasks[id]
		if task == nil || task.Status != StatusLeased || task.LeaseExpiresAt == nil {
			delete(s.active, id)
			continue
		}
		if now.Before(*task.LeaseExpiresAt) {
			continue
		}

		delete(s.active, id)
		task.LeaseOwner = ""
		task.LeaseExpiresAt = nil
		task.LastError = "lease expired"
		task.UpdatedAt = now

		if task.Attempts < task.MaxAttempts {
			task.Status = StatusPending
			s.pending = append(s.pending, task.ID)
			requeued++
		} else {
			task.Status = StatusDead
			deadLettered++
		}
	}

	return requeued, deadLettered
}

// Stats returns point-in-time queue and lease cardinalities.
func (s *MemoryStore) Stats() (pendingDepth int, activeLeases int, totalTasks int) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.pending), len(s.active), len(s.tasks)
}
