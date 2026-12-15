package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/fluxaro/tachyon/internal/config"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(io.Discard, nil))
}

func TestHealthzReadyzAndNotFound(t *testing.T) {
	t.Parallel()

	s := NewServer(Deps{
		Logger: discardLogger(),
		ReadinessChecks: []ReadinessCheck{
			{Name: "redis", Check: func(context.Context) error { return nil }},
			{Name: "postgres", Check: func(context.Context) error { return nil }},
		},
	}, config.ServerConfig{MaxBodyBytes: 1024})

	// /healthz
	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/healthz", nil)
	s.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Body.String() != "ok" {
		t.Fatalf("/healthz = %d %q, want 200 ok", rec.Code, rec.Body.String())
	}

	// /readyz passing
	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/readyz", nil)
	s.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("/readyz = %d, want 200", rec.Code)
	}

	// Unknown route -> OpenAI 404 JSON
	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/v1/unknown", nil)
	s.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("/v1/unknown = %d, want 404", rec.Code)
	}
	var errResp apiErrorEnvelope
	if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil {
		t.Fatalf("unmarshal 404 body: %v", err)
	}
	if errResp.Error.Type != ErrTypeInvalidRequest || errResp.Error.Code != "not_found" {
		t.Fatalf("unexpected 404 body: %+v", errResp)
	}

	// /readyz failing
	sFail := NewServer(Deps{
		Logger: discardLogger(),
		ReadinessChecks: []ReadinessCheck{
			{Name: "redis", Check: func(context.Context) error { return nil }},
			{Name: "postgres", Check: func(context.Context) error { return errors.New("down") }},
		},
	}, config.ServerConfig{})
	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/readyz", nil)
	sFail.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("/readyz failing = %d, want 503", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "postgres") || strings.Contains(rec.Body.String(), "redis") {
		t.Fatalf("unexpected /readyz failing body: %s", rec.Body.String())
	}
}

func TestMiddlewareRecoverRequestIDAccessLogFlushAndBodyLimit(t *testing.T) {
	t.Parallel()

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))

	// Panic recovery + RequestID propagation.
	var ctxReqID string
	panicHandler := Recover(logger)(RequestID()(AccessLog(logger, nil)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctxReqID = RequestIDFromContext(r.Context())
		if r.URL.Path == "/panic" {
			panic("boom")
		}
		w.WriteHeader(http.StatusCreated)
		rc := http.NewResponseController(w)
		if err := rc.Flush(); err != nil {
			t.Errorf("Flush via ResponseController failed: %v", err)
		}
		_, _ = w.Write([]byte("ok"))
	}))))

	// 1) Valid inbound X-Request-ID + Flush check.
	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/ok", nil)
	req.Header.Set("X-Request-ID", "client-req-123456")
	panicHandler.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated || !rec.Flushed {
		t.Fatalf("code=%d flushed=%v, want 201 true", rec.Code, rec.Flushed)
	}
	if ctxReqID != "client-req-123456" || rec.Header().Get("X-Request-ID") != "client-req-123456" {
		t.Fatalf("request id mismatch: ctx=%q hdr=%q", ctxReqID, rec.Header().Get("X-Request-ID"))
	}

	// 2) Invalid inbound X-Request-ID replaced + panic recovered.
	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/panic", nil)
	req.Header.Set("X-Request-ID", "bad id!")
	panicHandler.ServeHTTP(rec, req)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("panic status = %d, want 500", rec.Code)
	}
	genID := rec.Header().Get("X-Request-ID")
	if !strings.HasPrefix(genID, "req_") {
		t.Fatalf("expected generated req_ ID, got %q", genID)
	}
	if !strings.Contains(logBuf.String(), genID) {
		t.Fatalf("panic log missing request_id %q: %s", genID, logBuf.String())
	}

	// 3) BodyLimit middleware.
	limited := BodyLimit(10)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, err := io.ReadAll(r.Body)
		if err != nil {
			var mbe *http.MaxBytesError
			if errors.As(err, &mbe) {
				WriteError(w, http.StatusRequestEntityTooLarge, ErrTypeInvalidRequest, "request_too_large", "too big")
				return
			}
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))

	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/limit", strings.NewReader("12345678901"))
	limited.ServeHTTP(rec, req)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("BodyLimit status = %d, want 413", rec.Code)
	}
}

func TestGracefulShutdown(t *testing.T) {
	t.Parallel()

	inFlightStarted := make(chan struct{})
	allowFinish := make(chan struct{})

	s := NewServer(Deps{Logger: discardLogger()}, config.ServerConfig{
		Listen:            "127.0.0.1:0",
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       30 * time.Second,
		ShutdownTimeout:   5 * time.Second,
	})

	// Wrap handler to intercept a slow request.
	base := s.Handler()
	s.handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/slow" {
			close(inFlightStarted)
			<-allowFinish
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("done"))
			return
		}
		base.ServeHTTP(w, r)
	})

	ctx, cancel := context.WithCancel(context.Background())
	runErrCh := make(chan error, 1)
	go func() {
		runErrCh <- s.Run(ctx)
	}()

	// Wait for Addr() to be populated.
	var addr string
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		addr = s.Addr()
		if addr != "" {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if addr == "" {
		cancel()
		t.Fatal("server did not bind an address in time")
	}

	reqDoneCh := make(chan int, 1)
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	go func() {
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+addr+"/slow", nil)
		resp, err := client.Do(req)
		if err != nil {
			reqDoneCh <- -1
			return
		}
		_ = resp.Body.Close()
		reqDoneCh <- resp.StatusCode
	}()

	<-inFlightStarted
	cancel() // Trigger graceful shutdown while /slow is in flight.
	time.Sleep(30 * time.Millisecond)
	close(allowFinish)

	if status := <-reqDoneCh; status != http.StatusOK {
		t.Fatalf("in-flight request status = %d, want 200", status)
	}
	if err := <-runErrCh; err != nil {
		t.Fatalf("Run returned error: %v", err)
	}
}
