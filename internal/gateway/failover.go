package gateway

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/fluxaro/tachyon/internal/provider"
	"github.com/fluxaro/tachyon/internal/router"
	"github.com/fluxaro/tachyon/internal/stream"
)

const defaultMaxFailoverAttempts = 3

func (s *Server) allowAttempt(providerName string) (*router.Permit, bool) {
	if s.breakers == nil {
		return nil, true
	}
	b := s.breakers.Get(providerName)
	if b == nil {
		return nil, true
	}
	return b.Allow()
}

func (s *Server) logFailover(ctx context.Context, from, to string, err error) {
	s.logger.Warn("failover",
		"request_id", RequestIDFromContext(ctx),
		"from", from,
		"to", to,
		"reason", err.Error(),
	)
}

func nextProviderName(targets []Target, currentIdx int) string {
	if currentIdx+1 < len(targets) {
		return targets[currentIdx+1].Provider.Name()
	}
	return ""
}

func (s *Server) executeChatFailover(
	w http.ResponseWriter,
	r *http.Request,
	targets []Target,
	req *provider.ChatRequest,
) (*provider.ChatResponse, Target, int, bool) {
	ctx := r.Context()
	maxAttempts := min(len(targets), s.maxAttempts)
	tried := make([]string, 0, maxAttempts)
	var lastErr error

	for i := 0; i < len(targets) && len(tried) < maxAttempts; i++ {
		if ctx.Err() != nil {
			return nil, Target{}, 0, false
		}

		target := targets[i]
		permit, ok := s.allowAttempt(target.Provider.Name())
		if !ok {
			continue
		}

		attemptReq := *req
		attemptReq.Model = target.UpstreamModel

		resp, err := target.Provider.Chat(ctx, &attemptReq)
		if err == nil {
			permit.Done(nil)
			return resp, target, len(tried), true
		}

		if ctx.Err() != nil {
			return nil, Target{}, 0, false
		}

		permit.Done(err)
		if !provider.IsRetryable(err) {
			s.writeProviderError(w, err)
			return nil, Target{}, 0, false
		}

		lastErr = err
		tried = append(tried, target.Provider.Name())
		s.logFailover(ctx, target.Provider.Name(), nextProviderName(targets, i), err)
	}

	s.writeAllFailedError(w, tried, lastErr)
	return nil, Target{}, 0, false
}

type committedStream struct {
	stream     provider.Stream
	firstChunk *provider.Chunk
	permit     *router.Permit
	target     Target
	failovers  int
}

func (s *Server) executeStreamFailover(
	w http.ResponseWriter,
	r *http.Request,
	targets []Target,
	req *provider.ChatRequest,
) (*committedStream, bool) {
	ctx := r.Context()
	maxAttempts := min(len(targets), s.maxAttempts)
	tried := make([]string, 0, maxAttempts)
	var lastErr error

	for i := 0; i < len(targets) && len(tried) < maxAttempts; i++ {
		if ctx.Err() != nil {
			return nil, false
		}

		target := targets[i]
		permit, ok := s.allowAttempt(target.Provider.Name())
		if !ok {
			continue
		}

		attemptReq := *req
		attemptReq.Model = target.UpstreamModel
		attemptReq.StreamOptions = &provider.StreamOptions{IncludeUsage: true}

		st, err := target.Provider.ChatStream(ctx, &attemptReq)
		if err != nil {
			if ctx.Err() != nil {
				return nil, false
			}
			permit.Done(err)
			if !provider.IsRetryable(err) {
				s.writeProviderError(w, err)
				return nil, false
			}
			lastErr = err
			tried = append(tried, target.Provider.Name())
			s.logFailover(ctx, target.Provider.Name(), nextProviderName(targets, i), err)
			continue
		}

		firstChunk, err := readFirstNonEmptyChunk(st)
		if err != nil {
			_ = st.Close()
			if ctx.Err() != nil {
				return nil, false
			}
			if errors.Is(err, io.EOF) {
				err = &provider.ProviderError{
					Provider:  target.Provider.Name(),
					Status:    http.StatusBadGateway,
					Retryable: true,
					Err:       errors.New("upstream closed stream before first chunk"),
				}
			}
			permit.Done(err)
			if !provider.IsRetryable(err) {
				s.writeProviderError(w, err)
				return nil, false
			}
			lastErr = err
			tried = append(tried, target.Provider.Name())
			s.logFailover(ctx, target.Provider.Name(), nextProviderName(targets, i), err)
			continue
		}

		return &committedStream{
			stream:     st,
			firstChunk: firstChunk,
			permit:     permit,
			target:     target,
			failovers:  len(tried),
		}, true
	}

	s.writeAllFailedError(w, tried, lastErr)
	return nil, false
}

func (s *Server) writeAllFailedError(w http.ResponseWriter, tried []string, lastErr error) {
	w.Header().Set("X-Tachyon-Attempts", strconv.Itoa(len(tried)))
	if len(tried) == 0 {
		WriteError(w, http.StatusServiceUnavailable, ErrTypeUpstream, "upstream_error", "all upstream providers unavailable")
		return
	}
	status := http.StatusBadGateway
	var pe *provider.ProviderError
	if errors.As(lastErr, &pe) && (pe.Status == http.StatusServiceUnavailable || pe.Status == http.StatusGatewayTimeout) {
		status = pe.Status
	}
	msg := fmt.Sprintf("all upstream providers failed (%s)", strings.Join(tried, ", "))
	WriteError(w, status, ErrTypeUpstream, "upstream_error", msg)
}

func setSuccessHeaders(w http.ResponseWriter, providerName string, failovers int) {
	w.Header().Set("X-Tachyon-Provider", providerName)
	w.Header().Set("X-Tachyon-Failovers", strconv.Itoa(failovers))
}

func readFirstNonEmptyChunk(st provider.Stream) (*provider.Chunk, error) {
	for {
		ch, err := st.Recv()
		if err != nil {
			return nil, err
		}
		if !ch.IsEmpty() {
			return ch, nil
		}
	}
}

func writeChunkSSE(sw *stream.Writer, ch *provider.Chunk, publicModel string, includeUsage bool, meter *stream.Meter) error {
	ch.Model = publicModel
	if !includeUsage {
		ch.Usage = nil
	}
	data, err := jsonMarshalChunk(ch)
	if err != nil {
		return err
	}
	meter.RecordChunk(len(data))
	return sw.WriteData(data)
}
