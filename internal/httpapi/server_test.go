package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/haoyuefeiwu/go-lease-dispatcher/pkg/dispatcher"
)

func TestHTTPAPILifecycle(t *testing.T) {
	disp := dispatcher.New(nil, dispatcher.Config{
		DefaultLeaseTTL: 5 * time.Second,
		MaxQueueSize:    1,
	})
	defer disp.Shutdown(context.Background())

	srv := NewServer(disp, nil)

	// 1. Submit task with Idempotency-Key header -> 201 Created.
	req := httptest.NewRequest(http.MethodPost, "/v1/tasks", bytes.NewBufferString(`{"type":"email.send","payload":{"to":"a@b.com"}}`))
	req.Header.Set("Idempotency-Key", "idem-1")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d: %s", rec.Code, rec.Body.String())
	}
	var sub dispatcher.SubmitResult
	if err := json.Unmarshal(rec.Body.Bytes(), &sub); err != nil {
		t.Fatalf("decode submit response: %v", err)
	}

	// 2. Duplicate submit with same Idempotency-Key -> 200 OK.
	req2 := httptest.NewRequest(http.MethodPost, "/v1/tasks", bytes.NewBufferString(`{"type":"email.send"}`))
	req2.Header.Set("Idempotency-Key", "idem-1")
	rec2 := httptest.NewRecorder()
	srv.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("expected 200 on idempotent hit, got %d", rec2.Code)
	}

	// 3. Second distinct task hits MaxQueueSize=1 -> 429 Too Many Requests.
	reqFull := httptest.NewRequest(http.MethodPost, "/v1/tasks", bytes.NewBufferString(`{"type":"email.send"}`))
	recFull := httptest.NewRecorder()
	srv.ServeHTTP(recFull, reqFull)
	if recFull.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429 on full queue, got %d", recFull.Code)
	}

	// 4. Acquire lease -> 200 OK.
	reqAcq := httptest.NewRequest(http.MethodPost, "/v1/leases/acquire", bytes.NewBufferString(`{"worker_id":"w-1"}`))
	recAcq := httptest.NewRecorder()
	srv.ServeHTTP(recAcq, reqAcq)
	if recAcq.Code != http.StatusOK {
		t.Fatalf("expected 200 on acquire, got %d", recAcq.Code)
	}
	var lease dispatcher.Lease
	_ = json.Unmarshal(recAcq.Body.Bytes(), &lease)

	// 5. Acquire when empty -> 204 No Content.
	reqEmpty := httptest.NewRequest(http.MethodPost, "/v1/leases/acquire", bytes.NewBufferString(`{"worker_id":"w-2"}`))
	recEmpty := httptest.NewRecorder()
	srv.ServeHTTP(recEmpty, reqEmpty)
	if recEmpty.Code != http.StatusNoContent {
		t.Fatalf("expected 204 on empty queue, got %d", recEmpty.Code)
	}

	// 6. Ack with wrong fencing token -> 409 Conflict.
	reqBadAck := httptest.NewRequest(http.MethodPost, "/v1/tasks/"+sub.Task.ID+"/ack", bytes.NewBufferString(`{"worker_id":"w-1","fencing_token":999}`))
	recBadAck := httptest.NewRecorder()
	srv.ServeHTTP(recBadAck, reqBadAck)
	if recBadAck.Code != http.StatusConflict {
		t.Fatalf("expected 409 on stale fencing token, got %d", recBadAck.Code)
	}

	// 7. Ack with valid fencing token -> 200 OK.
	ackBody, _ := json.Marshal(map[string]any{
		"worker_id":     "w-1",
		"fencing_token": lease.FencingToken,
		"result":        map[string]bool{"sent": true},
	})
	reqAck := httptest.NewRequest(http.MethodPost, "/v1/tasks/"+sub.Task.ID+"/ack", bytes.NewReader(ackBody))
	recAck := httptest.NewRecorder()
	srv.ServeHTTP(recAck, reqAck)
	if recAck.Code != http.StatusOK {
		t.Fatalf("expected 200 on valid ack, got %d: %s", recAck.Code, recAck.Body.String())
	}

	// 8. Fetch task -> succeeded.
	reqGet := httptest.NewRequest(http.MethodGet, "/v1/tasks/"+sub.Task.ID, nil)
	recGet := httptest.NewRecorder()
	srv.ServeHTTP(recGet, reqGet)
	if recGet.Code != http.StatusOK {
		t.Fatalf("expected 200 on get, got %d", recGet.Code)
	}
}
