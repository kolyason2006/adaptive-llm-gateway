package gateway

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	maxRequestBytes  = 256 * 1024
	maxResponseBytes = 4 * 1024 * 1024
)

type message struct {
	Role    string  `json:"role"`
	Content *string `json:"content"`
}

type chatRequest struct {
	Model    string    `json:"model"`
	Messages []message `json:"messages"`
	Stream   bool      `json:"stream,omitempty"`
}

type choice struct {
	Index        int     `json:"index"`
	Message      message `json:"message"`
	FinishReason string  `json:"finish_reason,omitempty"`
}

type chatResponse struct {
	ID      string   `json:"id"`
	Object  string   `json:"object"`
	Created int64    `json:"created"`
	Model   string   `json:"model"`
	Choices []choice `json:"choices"`
}

type apiError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

type Gateway struct {
	models       map[string]*modelPool
	ordered      []*modelPool
	client       *http.Client
	logger       *slog.Logger
	token        [sha256.Size]byte
	limiter      *rateLimiter
	tryTimeout   time.Duration
	totalTimeout time.Duration
	forwardChat  bool
	local        *localServices
	telemetry    *telemetry
}

func New(cfg Config, token string, logger *slog.Logger) (*Gateway, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if !validToken(token) {
		return nil, fmt.Errorf("set a valid GATEWAY_TOKEN")
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.MaxIdleConnsPerHost = 16
	gateway := &Gateway{
		models: make(map[string]*modelPool),
		client: &http.Client{
			Transport: transport,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		logger: logger, token: sha256.Sum256([]byte(token)),
		limiter: cfg.RateLimit.limiter(), tryTimeout: cfg.timeout(),
		totalTimeout: cfg.totalTimeout(), forwardChat: cfg.ForwardChat,
	}
	for _, model := range cfg.Models {
		pool := newPool(model)
		gateway.models[model.ID] = pool
		gateway.ordered = append(gateway.ordered, pool)
	}
	return gateway, nil
}

func (g *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	requestID := rand.Text()
	w.Header().Set("X-Request-ID", requestID)
	w.Header().Set("Cache-Control", "no-store")

	var method string
	switch r.URL.Path {
	case "/local/status", "/local/load":
		if g.local != nil {
			g.serveLocal(w, r)
			return
		}
		writeError(w, http.StatusNotFound, "not_found", "Endpoint not found")
		return
	case "/", "/health/ready", "/v1/models", "/metrics":
		method = http.MethodGet
	case "/v1/chat/completions":
		method = http.MethodPost
	default:
		writeError(w, http.StatusNotFound, "not_found", "Endpoint not found")
		return
	}
	if r.Method != method {
		w.Header().Set("Allow", method)
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "Method not allowed")
		return
	}
	if r.URL.Path == "/" {
		serveDashboard(w)
		return
	}
	if r.URL.Path == "/health/ready" {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
		return
	}
	if !g.authenticate(w, r) {
		return
	}
	switch r.URL.Path {
	case "/v1/models":
		type modelInfo struct {
			ID     string `json:"id"`
			Object string `json:"object"`
		}
		models := make([]modelInfo, 0, len(g.ordered))
		for _, pool := range g.ordered {
			models = append(models, modelInfo{ID: pool.id, Object: "model"})
		}
		writeJSON(w, http.StatusOK, map[string]any{"object": "list", "data": models})
	case "/metrics":
		now := time.Now()
		models := make([]modelMetrics, 0, len(g.ordered))
		for _, pool := range g.ordered {
			models = append(models, pool.metrics(now))
		}
		writeJSON(w, http.StatusOK, map[string]any{"models": models, "rate_limit": g.limiter.status()})
	case "/v1/chat/completions":
		if g.permitChat(w, r) {
			g.chat(w, r, requestID)
		}
	}
}

func (g *Gateway) authenticate(w http.ResponseWriter, r *http.Request) bool {
	if authorized(r, g.token) {
		return true
	}
	w.Header().Set("WWW-Authenticate", "Bearer")
	writeError(w, http.StatusUnauthorized, "unauthorized", "Valid Bearer token required")
	return false
}

func authorized(r *http.Request, expected [sha256.Size]byte) bool {
	headers := r.Header.Values("Authorization")
	if len(headers) != 1 {
		return false
	}
	scheme, token, ok := strings.Cut(headers[0], " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return false
	}
	actual := sha256.Sum256([]byte(token))
	return subtle.ConstantTimeCompare(actual[:], expected[:]) == 1
}

func (g *Gateway) chat(w http.ResponseWriter, r *http.Request, requestID string) {
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxRequestBytes))
	receivedAt := time.Now()
	var limitError *http.MaxBytesError
	switch {
	case errors.As(err, &limitError):
		writeError(w, http.StatusRequestEntityTooLarge, "body_too_large", "Request body exceeds 256 KiB")
		return
	case err != nil:
		writeError(w, http.StatusBadRequest, "invalid_body", "Cannot read request body")
		return
	}
	ctx, cancel := context.WithDeadline(r.Context(), receivedAt.Add(g.totalTimeout))
	defer cancel()

	var input chatRequest
	var payload map[string]json.RawMessage
	if g.forwardChat {
		if !utf8.Valid(raw) || json.Unmarshal(raw, &payload) != nil ||
			json.Unmarshal(payload["model"], &input.Model) != nil || input.Model == "" ||
			(payload["stream"] != nil && json.Unmarshal(payload["stream"], &input.Stream) != nil) {
			writeError(w, http.StatusBadRequest, "invalid_request", "Expected JSON with a model name and optional stream flag")
			return
		}
	} else if !utf8.Valid(raw) || json.Unmarshal(raw, &input) != nil ||
		input.Model == "" || len(input.Messages) == 0 {
		writeError(w, http.StatusBadRequest, "invalid_request", "Expected JSON with model and nonempty messages")
		return
	}
	for _, msg := range input.Messages {
		if msg.Content == nil || (msg.Role != "system" && msg.Role != "user" && msg.Role != "assistant") {
			writeError(w, http.StatusBadRequest, "invalid_message", "Expected a valid role and text content")
			return
		}
	}
	if input.Stream && !g.forwardChat {
		writeError(w, http.StatusBadRequest, "stream_not_supported", "Streaming is unavailable")
		return
	}
	pool, exists := g.models[input.Model]
	if !exists {
		writeError(w, http.StatusBadRequest, "unknown_model", "Unknown logical model")
		return
	}

	result := unavailable
	var exclude *backend
	var upstreamTime time.Duration
	for range 2 {
		if ctx.Err() != nil {
			break
		}
		reservation := pool.reserve(time.Now(), exclude)
		if reservation == nil {
			break
		}
		start := time.Now()
		tryCtx, stop := context.WithTimeout(ctx, g.tryTimeout)
		var selected choice
		var attemptResult outcome
		if g.forwardChat {
			attemptResult = g.forward(tryCtx, w, reservation.server.config, pool.id, payload, input.Stream)
		} else {
			selected, attemptResult = g.call(tryCtx, reservation.server.config, input)
		}
		stop()
		finished := time.Now()
		elapsed := finished.Sub(start)
		upstreamTime += elapsed
		result = attemptResult
		pool.finish(reservation, result, elapsed, finished)
		if g.telemetry != nil {
			g.telemetry.recordAttempt(pool.id, reservation.server.config.ID, result, elapsed)
		}
		g.logger.Info("upstream_attempt", "request_id", requestID, "model", pool.id,
			"server", reservation.server.config.ID, "duration_ms", millis(elapsed),
			"outcome", string(result))

		if g.forwardChat && (result == success || result == rejected || result == interrupted) {
			return
		}
		if result == success {
			w.Header().Set("X-Backend-ID", reservation.server.config.ID)
			w.Header().Set("Server-Timing", fmt.Sprintf("upstream;dur=%.3f", millis(upstreamTime)))
			writeJSON(w, http.StatusOK, chatResponse{
				ID: "chatcmpl-" + requestID, Object: "chat.completion",
				Created: time.Now().Unix(), Model: pool.id, Choices: []choice{selected},
			})
			return
		}
		if !result.temporary() {
			break
		}
		exclude = reservation.server
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		result = timeout
	}
	switch result {
	case timeout:
		writeError(w, http.StatusGatewayTimeout, "upstream_timeout", "Model server timed out")
	case invalid:
		writeError(w, http.StatusBadGateway, "invalid_upstream", "Invalid response from model server")
	case cancelled:
		return
	default:
		writeError(w, http.StatusServiceUnavailable, "upstream_unavailable", "Model server unavailable")
	}
}

func (g *Gateway) call(ctx context.Context, server ServerConfig, input chatRequest) (choice, outcome) {
	input.Model = server.UpstreamModel
	body, _ := json.Marshal(struct {
		chatRequest
		ReasoningEffort string `json:"reasoning_effort,omitempty"`
	}{chatRequest: input, ReasoningEffort: server.ReasoningEffort})
	resp, result := g.openUpstream(ctx, server, body)
	if result != success {
		return choice{}, result
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return choice{}, invalid
	}

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return choice{}, transportOutcome(ctx, err)
	}
	var output chatResponse
	if len(raw) > maxResponseBytes || !utf8.Valid(raw) || json.Unmarshal(raw, &output) != nil ||
		len(output.Choices) == 0 || output.Choices[0].Message.Content == nil {
		return choice{}, invalid
	}
	if ctx.Err() != nil {
		return choice{}, transportOutcome(ctx, ctx.Err())
	}
	selected := output.Choices[0]
	selected.Index = 0
	selected.Message.Role = "assistant"
	return selected, success
}

func transportOutcome(ctx context.Context, err error) outcome {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) {
		return timeout
	}
	if errors.Is(ctx.Err(), context.Canceled) {
		return cancelled
	}
	return unavailable
}

func millis(duration time.Duration) float64 {
	return float64(duration) / float64(time.Millisecond)
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]apiError{"error": {Code: code, Message: message}})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
