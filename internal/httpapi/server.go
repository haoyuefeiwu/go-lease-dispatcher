package httpapi

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/haoyuefeiwu/go-lease-dispatcher/pkg/dispatcher"
)

const maxBodyBytes = 1 << 20 // 1 MiB request cap

// Server wraps a Dispatcher with a Go 1.22 net/http REST control plane.
type Server struct {
	disp   *dispatcher.Dispatcher
	logger *slog.Logger
	mux    *http.ServeMux
}

// NewServer constructs the HTTP API handler.
func NewServer(disp *dispatcher.Dispatcher, logger *slog.Logger) *Server {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	s := &Server{
		disp:   disp,
		logger: logger,
		mux:    http.NewServeMux(),
	}
	s.routes()
	return s
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	s.mux.ServeHTTP(w, r)
	s.logger.Info("http_request",
		"method", r.Method,
		"path", r.URL.Path,
		"duration_ms", time.Since(start).Milliseconds(),
	)
}

func (s *Server) routes() {
	s.mux.HandleFunc("GET /healthz", s.handleHealth)
	s.mux.HandleFunc("GET /v1/metrics", s.handleMetrics)
	s.mux.HandleFunc("POST /v1/tasks", s.handleSubmitTask)
	s.mux.HandleFunc("GET /v1/tasks/{id}", s.handleGetTask)
	s.mux.HandleFunc("POST /v1/leases/acquire", s.handleAcquire)
	s.mux.HandleFunc("POST /v1/tasks/{id}/renew", s.handleRenew)
	s.mux.HandleFunc("POST /v1/tasks/{id}/ack", s.handleAck)
	s.mux.HandleFunc("POST /v1/tasks/{id}/nack", s.handleNack)
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.disp.Metrics())
}

func (s *Server) handleSubmitTask(w http.ResponseWriter, r *http.Request) {
	var req dispatcher.SubmitRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if req.IdempotencyKey == "" {
		req.IdempotencyKey = r.Header.Get("Idempotency-Key")
	}

	res, err := s.disp.Submit(req)
	if err != nil {
		mapDomainError(w, err)
		return
	}

	status := http.StatusCreated
	if res.Deduplicated {
		status = http.StatusOK
	}
	writeJSON(w, status, res)
}

func (s *Server) handleGetTask(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	task, err := s.disp.Get(id)
	if err != nil {
		mapDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, task)
}

type acquireRequest struct {
	WorkerID      string `json:"worker_id"`
	LeaseTTLMS    int64  `json:"lease_ttl_ms,omitempty"`
}

func (s *Server) handleAcquire(w http.ResponseWriter, r *http.Request) {
	var req acquireRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	ttl := time.Duration(req.LeaseTTLMS) * time.Millisecond
	lease, ok, err := s.disp.Acquire(req.WorkerID, ttl)
	if err != nil {
		mapDomainError(w, err)
		return
	}
	if !ok {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	writeJSON(w, http.StatusOK, lease)
}

type renewRequest struct {
	WorkerID     string `json:"worker_id"`
	FencingToken uint64 `json:"fencing_token"`
	LeaseTTLMS   int64  `json:"lease_ttl_ms,omitempty"`
}

func (s *Server) handleRenew(w http.ResponseWriter, r *http.Request) {
	var req renewRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	ttl := time.Duration(req.LeaseTTLMS) * time.Millisecond
	lease, err := s.disp.Renew(r.PathValue("id"), req.WorkerID, req.FencingToken, ttl)
	if err != nil {
		mapDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, lease)
}

type ackRequest struct {
	WorkerID     string          `json:"worker_id"`
	FencingToken uint64          `json:"fencing_token"`
	Result       json.RawMessage `json:"result,omitempty"`
}

func (s *Server) handleAck(w http.ResponseWriter, r *http.Request) {
	var req ackRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	task, err := s.disp.Ack(r.PathValue("id"), req.WorkerID, req.FencingToken, req.Result)
	if err != nil {
		mapDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, task)
}

type nackRequest struct {
	WorkerID     string `json:"worker_id"`
	FencingToken uint64 `json:"fencing_token"`
	Reason       string `json:"reason"`
	Retryable    bool   `json:"retryable"`
}

func (s *Server) handleNack(w http.ResponseWriter, r *http.Request) {
	var req nackRequest
	if err := decodeJSON(w, r, &req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	task, err := s.disp.Nack(r.PathValue("id"), req.WorkerID, req.FencingToken, req.Reason, req.Retryable)
	if err != nil {
		mapDomainError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, task)
}

func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	return nil
}

func mapDomainError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, dispatcher.ErrInvalidInput):
		writeError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, dispatcher.ErrNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, dispatcher.ErrQueueFull):
		writeError(w, http.StatusTooManyRequests, err.Error())
	case errors.Is(err, dispatcher.ErrStaleFencingToken),
		errors.Is(err, dispatcher.ErrLeaseExpired),
		errors.Is(err, dispatcher.ErrInvalidTransition):
		writeError(w, http.StatusConflict, err.Error())
	case errors.Is(err, dispatcher.ErrClosed):
		writeError(w, http.StatusServiceUnavailable, err.Error())
	default:
		writeError(w, http.StatusInternalServerError, "internal server error")
	}
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
