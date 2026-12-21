package gateway

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"

	"github.com/fluxaro/tachyon/internal/auth"
	"github.com/fluxaro/tachyon/internal/limiter"
	"github.com/fluxaro/tachyon/internal/privacy"
	"github.com/fluxaro/tachyon/internal/provider"
)

const maxBatchRequests = 1000

// BatchRequestCounts tracks progress of a batch job.
type BatchRequestCounts struct {
	Total     int `json:"total"`
	Completed int `json:"completed"`
	Failed    int `json:"failed"`
}

// BatchItemResult holds the outcome of a single request in a batch.
type BatchItemResult struct {
	CustomID   string                 `json:"custom_id"`
	StatusCode int                    `json:"status_code"`
	Response   *provider.ChatResponse `json:"response,omitempty"`
	Error      string                 `json:"error,omitempty"`
}

// BatchJob represents an asynchronous /v1/batches job.
type BatchJob struct {
	ID            string             `json:"id"`
	Object        string             `json:"object"`
	Endpoint      string             `json:"endpoint"`
	Status        string             `json:"status"`
	RequestCounts BatchRequestCounts `json:"request_counts"`
	Results       []BatchItemResult  `json:"results,omitempty"`
	CreatedAt     int64              `json:"created_at"`
	CompletedAt   *int64             `json:"completed_at,omitempty"`

	keyID     string
	principal *auth.Principal
	items     []batchInputItem
	cancel    context.CancelFunc
}

type batchInputItem struct {
	CustomID string               `json:"custom_id"`
	Body     provider.ChatRequest `json:"body"`
}

type createBatchReq struct {
	Endpoint string           `json:"endpoint"`
	Requests []batchInputItem `json:"requests"`
}

// BatchQueue manages asynchronous background execution of /v1/batches jobs.
type BatchQueue struct {
	mu     sync.RWMutex
	jobs   map[string]*BatchJob
	ch     chan *BatchJob
	closed bool
	wg     sync.WaitGroup
	ctx    context.Context
	cancel context.CancelFunc
}

// NewBatchQueue creates a BatchQueue with a single background worker.
func NewBatchQueue(parentCtx context.Context, srv *Server) *BatchQueue {
	ctx, cancel := context.WithCancel(parentCtx)
	q := &BatchQueue{
		jobs:   make(map[string]*BatchJob),
		ch:     make(chan *BatchJob, 64),
		ctx:    ctx,
		cancel: cancel,
	}
	q.wg.Add(1)
	go q.worker(ctx, srv)
	return q
}

func (q *BatchQueue) worker(ctx context.Context, srv *Server) {
	defer q.wg.Done()
	for {
		select {
		case job, ok := <-q.ch:
			if !ok {
				return
			}
			q.executeJob(ctx, srv, job)
		case <-ctx.Done():
			return
		}
	}
}

func (q *BatchQueue) executeJob(ctx context.Context, srv *Server, job *BatchJob) {
	jobCtx, cancel := context.WithCancel(ctx)
	q.mu.Lock()
	if job.Status == "cancelled" {
		q.mu.Unlock()
		cancel()
		return
	}
	job.cancel = cancel
	q.mu.Unlock()
	defer cancel()

	results := make([]BatchItemResult, 0, len(job.items))
	completed := 0
	failed := 0

	for _, item := range job.items {
		if jobCtx.Err() != nil {
			q.mu.Lock()
			job.Status = "cancelled"
			q.mu.Unlock()
			return
		}

		res := q.runOneItem(jobCtx, srv, job.principal, item)
		results = append(results, res)
		if res.Error != "" {
			failed++
		} else {
			completed++
		}

		q.mu.Lock()
		job.RequestCounts.Completed = completed
		job.RequestCounts.Failed = failed
		q.mu.Unlock()
	}

	now := srv.clock().Unix()
	q.mu.Lock()
	if job.Status != "cancelled" {
		job.Status = "completed"
	}
	job.Results = results
	job.CompletedAt = &now
	q.mu.Unlock()
}

func (q *BatchQueue) runOneItem(ctx context.Context, srv *Server, pr *auth.Principal, item batchInputItem) BatchItemResult {
	req := item.Body
	req.Stream = false
	publicModel := req.Model

	if srv.router == nil {
		return BatchItemResult{CustomID: item.CustomID, StatusCode: http.StatusNotFound, Error: "router not configured"}
	}
	targets, err := srv.router.Plan(req.Model)
	if err != nil || len(targets) == 0 {
		return BatchItemResult{CustomID: item.CustomID, StatusCode: http.StatusNotFound, Error: fmt.Sprintf("model %q not found", req.Model)}
	}

	var resv limiter.Reservation
	hasResv := false
	estTok := limiter.CountPromptTokens(&req)
	if srv.limiter != nil && pr != nil {
		var maxIn int64
		for i := range min(len(targets), srv.maxAttempts) {
			if targets[i].Prices.InputMicroUSD > maxIn {
				maxIn = targets[i].Prices.InputMicroUSD
			}
		}
		estCost := limiter.EstimateCost(estTok, 0, maxIn, 0)
		var denial *limiter.Denial
		resv, denial, err = srv.limiter.Reserve(ctx, *pr, estTok, estCost)
		if denial != nil {
			return BatchItemResult{CustomID: item.CustomID, StatusCode: http.StatusTooManyRequests, Error: denial.Message}
		}
		if err != nil {
			return BatchItemResult{CustomID: item.CustomID, StatusCode: http.StatusServiceUnavailable, Error: "limiter unavailable"}
		}
		hasResv = true
	}

	var mapping *privacy.Mapping
	if srv.redactor != nil {
		req.Messages, mapping = srv.redactor.RedactMessages(req.Messages)
		defer mapping.Release()
	}

	for i := 0; i < len(targets) && i < srv.maxAttempts; i++ {
		t := targets[i]
		attempt := req
		attempt.Model = t.UpstreamModel
		resp, err := t.Provider.Chat(ctx, &attempt)
		if err != nil {
			if !provider.IsRetryable(err) {
				if hasResv {
					_ = srv.limiter.Release(ctx, resv)
				}
				return BatchItemResult{CustomID: item.CustomID, StatusCode: http.StatusBadRequest, Error: err.Error()}
			}
			continue
		}
		resp = privacy.RehydrateResponse(resp, mapping)
		resp.Model = publicModel
		if hasResv {
			inTok, outTok := estTok, 0
			if resp.Usage != nil {
				inTok = resp.Usage.PromptTokens
				outTok = resp.Usage.CompletionTokens
			}
			cost := limiter.EstimateCost(inTok, outTok, t.Prices.InputMicroUSD, t.Prices.OutputMicroUSD)
			_ = srv.limiter.Reconcile(ctx, resv, inTok+outTok, cost)
		}
		return BatchItemResult{CustomID: item.CustomID, StatusCode: http.StatusOK, Response: resp}
	}

	if hasResv {
		_ = srv.limiter.Release(ctx, resv)
	}
	return BatchItemResult{CustomID: item.CustomID, StatusCode: http.StatusBadGateway, Error: "all upstream providers failed"}
}

// Shutdown stops the background batch worker and waits for it to exit.
func (q *BatchQueue) Shutdown(ctx context.Context) error {
	if q == nil {
		return nil
	}
	q.mu.Lock()
	if !q.closed {
		q.closed = true
		close(q.ch)
	}
	q.mu.Unlock()
	q.cancel()

	done := make(chan struct{})
	go func() {
		q.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Server) handleCreateBatch(w http.ResponseWriter, r *http.Request) {
	if s.batches == nil {
		WriteError(w, http.StatusServiceUnavailable, ErrTypeServer, "batches_unavailable", "batch queue not enabled")
		return
	}
	var req createBatchReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		WriteError(w, http.StatusBadRequest, ErrTypeInvalidRequest, "invalid_json", "invalid JSON request body")
		return
	}
	if req.Endpoint == "" {
		req.Endpoint = "/v1/chat/completions"
	}
	if req.Endpoint != "/v1/chat/completions" {
		WriteError(w, http.StatusBadRequest, ErrTypeInvalidRequest, "invalid_request", "unsupported batch endpoint")
		return
	}
	if len(req.Requests) == 0 || len(req.Requests) > maxBatchRequests {
		WriteError(w, http.StatusBadRequest, ErrTypeInvalidRequest, "invalid_request", fmt.Sprintf("requests must contain 1..%d items", maxBatchRequests))
		return
	}

	pr, hasPr := PrincipalFromContext(r.Context())
	for i, item := range req.Requests {
		if item.Body.Model == "" || len(item.Body.Messages) == 0 {
			WriteError(w, http.StatusBadRequest, ErrTypeInvalidRequest, "invalid_request", fmt.Sprintf("request[%d] missing model or messages", i))
			return
		}
		if hasPr && s.auth != nil {
			if err := s.auth.AuthorizeModel(pr, item.Body.Model); err != nil {
				WriteError(w, http.StatusForbidden, ErrTypeAuthentication, "model_not_allowed", fmt.Sprintf("model %q is not allowed for this API key", item.Body.Model))
				return
			}
		}
	}

	var idBytes [8]byte
	_, _ = rand.Read(idBytes[:])
	job := &BatchJob{
		ID:            "batch_" + hex.EncodeToString(idBytes[:]),
		Object:        "batch",
		Endpoint:      req.Endpoint,
		Status:        "in_progress",
		RequestCounts: BatchRequestCounts{Total: len(req.Requests)},
		CreatedAt:     s.clock().Unix(),
		principal:     pr,
		items:         req.Requests,
	}
	if hasPr {
		job.keyID = pr.KeyID
	}

	s.batches.mu.Lock()
	if s.batches.closed {
		s.batches.mu.Unlock()
		WriteError(w, http.StatusServiceUnavailable, ErrTypeServer, "shutting_down", "batch queue is shutting down")
		return
	}
	s.batches.jobs[job.ID] = job
	s.batches.mu.Unlock()

	select {
	case s.batches.ch <- job:
	default:
		WriteError(w, http.StatusTooManyRequests, ErrTypeRateLimit, "queue_full", "batch queue is full")
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(job)
}

func (s *Server) handleGetBatch(w http.ResponseWriter, r *http.Request) {
	if s.batches == nil {
		WriteError(w, http.StatusServiceUnavailable, ErrTypeServer, "batches_unavailable", "batch queue not enabled")
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	pr, hasPr := PrincipalFromContext(r.Context())

	s.batches.mu.RLock()
	job, ok := s.batches.jobs[id]
	if !ok {
		s.batches.mu.RUnlock()
		WriteError(w, http.StatusNotFound, ErrTypeInvalidRequest, "not_found", "batch not found")
		return
	}
	if hasPr && job.keyID != "" && job.keyID != pr.KeyID {
		s.batches.mu.RUnlock()
		WriteError(w, http.StatusNotFound, ErrTypeInvalidRequest, "not_found", "batch not found")
		return
	}
	cp := *job
	cp.Results = append([]BatchItemResult(nil), job.Results...)
	s.batches.mu.RUnlock()

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(cp)
}

func (s *Server) handleCancelBatch(w http.ResponseWriter, r *http.Request) {
	if s.batches == nil {
		WriteError(w, http.StatusServiceUnavailable, ErrTypeServer, "batches_unavailable", "batch queue not enabled")
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	pr, hasPr := PrincipalFromContext(r.Context())

	s.batches.mu.Lock()
	job, ok := s.batches.jobs[id]
	if !ok || (hasPr && job.keyID != "" && job.keyID != pr.KeyID) {
		s.batches.mu.Unlock()
		WriteError(w, http.StatusNotFound, ErrTypeInvalidRequest, "not_found", "batch not found")
		return
	}
	if job.Status == "in_progress" {
		job.Status = "cancelled"
		if job.cancel != nil {
			job.cancel()
		}
	}
	cp := *job
	s.batches.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(cp)
}

var _ = errors.Is
