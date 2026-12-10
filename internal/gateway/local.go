package gateway

import (
	"context"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"llm-gateway/internal/inference"
)

type localServices struct {
	ctx        context.Context
	redis      *redis.Client
	qdrantURL  string
	gatewayURL string
	mu         sync.Mutex
	redisUp    bool
	qdrantUp   bool
	batches    map[batchTarget]*loadBatch
}

type batchTarget struct {
	Model   string `json:"model"`
	Backend string `json:"backend"`
}

type batchStatus struct {
	batchTarget
	IntervalMS  int64  `json:"interval_ms"`
	RateLimited int    `json:"rate_limited"`
	Total       int    `json:"total"`
	Parallel    int    `json:"parallel"`
	Completed   int    `json:"completed"`
	Succeeded   int    `json:"succeeded"`
	Failed      int    `json:"failed"`
	State       string `json:"state"`
}

type loadBatch struct {
	batchStatus
	cancel context.CancelFunc
}

func (g *Gateway) StartLocal(ctx context.Context, baseURL, redisAddress, qdrantURL string) func() {
	local := &localServices{ctx: ctx, qdrantURL: qdrantURL, gatewayURL: baseURL + "/v1", batches: make(map[batchTarget]*loadBatch)}
	if redisAddress != "" {
		local.redis = redis.NewClient(&redis.Options{Addr: redisAddress, ContextTimeoutEnabled: true, MaxRetries: -1})
	}
	g.local = local
	var monitors sync.WaitGroup
	if local.redis != nil || local.qdrantURL != "" || g.telemetry != nil {
		monitors.Go(func() {
			repeat(ctx, time.Second, g.checkDependencies)
		})
	}
	if g.telemetry != nil {
		monitors.Go(func() {
			repeat(ctx, inference.SampleInterval, g.recordLoad)
		})
	}
	for _, pool := range g.ordered {
		for _, server := range pool.servers {
			if server.config.LoadURL == "" {
				continue
			}
			monitors.Go(func() {
				repeat(ctx, inference.SampleInterval, func(ctx context.Context) {
					load := g.readLoad(ctx, server.config)
					pool.mu.Lock()
					server.load = load
					pool.mu.Unlock()
				})
			})
		}
	}
	return func() {
		monitors.Wait()
		if local.redis != nil {
			_ = local.redis.Close()
		}
	}
}

func repeat(ctx context.Context, interval time.Duration, sample func(context.Context)) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		sample(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (g *Gateway) readLoad(ctx context.Context, server ServerConfig) inference.Load {
	if client := g.local.redis; client != nil {
		var sample inference.Load
		deadline, cancel := context.WithTimeout(ctx, 80*time.Millisecond)
		raw, err := client.Get(deadline, inference.RedisKey(server.ID)).Bytes()
		cancel()
		if now := time.Now(); err == nil && json.Unmarshal(raw, &sample) == nil &&
			sample.Active >= 0 && !sample.At.After(now) && now.Sub(sample.At) <= 400*time.Millisecond {
			return sample
		}
	}

	deadline, cancel := context.WithTimeout(ctx, 120*time.Millisecond)
	defer cancel()
	req, err := http.NewRequestWithContext(deadline, http.MethodGet, server.LoadURL, nil)
	if err != nil {
		return inference.Load{}
	}
	resp, err := g.client.Do(req)
	if err != nil {
		return inference.Load{}
	}
	defer resp.Body.Close()
	var sample inference.Load
	if resp.StatusCode != http.StatusOK || json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&sample) != nil ||
		sample.Active < 0 || sample.At.IsZero() {
		return inference.Load{}
	}
	sample.At = time.Now()
	return sample
}

func (g *Gateway) checkDependencies(ctx context.Context) {
	local := g.local
	redisUp := false
	if local.redis != nil {
		deadline, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
		redisUp = local.redis.Ping(deadline).Err() == nil
		cancel()
	}
	qdrantUp := false
	if local.qdrantURL != "" {
		deadline, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
		defer cancel()
		req, err := http.NewRequestWithContext(deadline, http.MethodGet, strings.TrimRight(local.qdrantURL, "/")+"/readyz", nil)
		if err == nil {
			res, err := g.client.Do(req)
			if err == nil {
				qdrantUp = res.StatusCode == http.StatusOK
				res.Body.Close()
			}
		}
	}
	local.mu.Lock()
	local.redisUp, local.qdrantUp = redisUp, qdrantUp
	local.mu.Unlock()
	if g.telemetry != nil {
		for name, up := range map[string]bool{"redis": redisUp, "qdrant": qdrantUp} {
			var value int64
			if up {
				value = 1
			}
			g.telemetry.serviceUp.Record(ctx, value, metric.WithAttributes(attribute.String("dependency", name)))
		}
	}
}

func (g *Gateway) serveLocal(w http.ResponseWriter, r *http.Request) {
	if !g.authenticate(w, r) {
		return
	}
	local := g.local
	if r.URL.Path == "/local/status" {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", "GET")
			writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "Expected GET")
			return
		}
		local.mu.Lock()
		defer local.mu.Unlock()
		batches := make([]batchStatus, 0, len(local.batches))
		for _, batch := range local.batches {
			batches = append(batches, batch.batchStatus)
		}
		status := map[string]any{"batches": batches, "telemetry": g.telemetry != nil}
		if local.redis != nil {
			status["redis"] = local.redisUp
		}
		if local.qdrantURL != "" {
			status["qdrant"] = local.qdrantUp
		}
		writeJSON(w, http.StatusOK, status)
		return
	}
	if r.Method != http.MethodPost && r.Method != http.MethodDelete {
		w.Header().Set("Allow", "POST, DELETE")
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "Expected POST or DELETE")
		return
	}

	var input struct {
		batchTarget
		IntervalMS int64           `json:"interval_ms"`
		Total      int             `json:"total"`
		Parallel   int             `json:"parallel"`
		Request    json.RawMessage `json:"request"`
	}
	if json.NewDecoder(http.MaxBytesReader(w, r.Body, maxRequestBytes)).Decode(&input) != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", "Expected a JSON body")
		return
	}
	pool := g.models[input.Model]
	if pool == nil {
		writeError(w, http.StatusBadRequest, "unknown_model", "Select an available model")
		return
	}
	baseURL := local.gatewayURL
	authorization := r.Header.Get("Authorization")
	upstreamModel := pool.id
	var reasoningEffort string
	if input.Backend != "" {
		var target *backend
		for _, server := range pool.servers {
			if server.config.ID == input.Backend && server.config.LoadURL != "" {
				target = server
				break
			}
		}
		if target == nil {
			writeError(w, http.StatusBadRequest, "unknown_backend", "Select a monitored inference endpoint")
			return
		}
		baseURL = target.config.BaseURL
		upstreamModel = target.config.UpstreamModel
		reasoningEffort = target.config.ReasoningEffort
		authorization = ""
		if target.config.key != "" {
			authorization = "Bearer " + target.config.key
		}
	}

	local.mu.Lock()
	defer local.mu.Unlock()
	current := local.batches[input.batchTarget]
	if r.Method == http.MethodDelete {
		if current != nil && current.State == "running" {
			current.State = "stopping"
			current.cancel()
		}
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if current != nil && (current.State == "running" || current.State == "stopping") {
		writeError(w, http.StatusConflict, "load_running", "A batch is already running on this backend")
		return
	}
	var payload map[string]json.RawMessage
	if input.Total <= 0 || input.Parallel <= 0 || input.Parallel > input.Total ||
		input.IntervalMS < 0 || input.IntervalMS > math.MaxInt64/int64(time.Millisecond) ||
		json.Unmarshal(input.Request, &payload) != nil || payload == nil {
		writeError(w, http.StatusBadRequest, "invalid_load", "Provide a JSON request, 1 ≤ parallel ≤ total and a nonnegative interval_ms")
		return
	}
	if input.Backend == "" || payload["model"] == nil {
		payload["model"], _ = json.Marshal(upstreamModel)
	}
	if payload["reasoning_effort"] == nil && reasoningEffort != "" {
		payload["reasoning_effort"], _ = json.Marshal(reasoningEffort)
	}
	body, _ := json.Marshal(payload)
	ctx, cancel := context.WithCancel(local.ctx)
	batch := &loadBatch{batchStatus: batchStatus{
		batchTarget: input.batchTarget, IntervalMS: input.IntervalMS, Total: input.Total, Parallel: input.Parallel, State: "running",
	}, cancel: cancel}
	local.batches[input.batchTarget] = batch
	go g.runBatch(ctx, batch, baseURL, authorization, body)
	writeJSON(w, http.StatusAccepted, batch.batchStatus)
}

func (g *Gateway) runBatch(ctx context.Context, batch *loadBatch, baseURL, authorization string, body []byte) {
	defer batch.cancel()
	jobs := make(chan struct{})
	var workers sync.WaitGroup
	for range batch.Parallel {
		workers.Go(func() {
			for range jobs {
				deadline, cancel := context.WithTimeout(ctx, g.totalTimeout)
				status := g.batchRequest(deadline, baseURL, authorization, body)
				cancel()
				g.local.mu.Lock()
				if ctx.Err() == nil {
					batch.Completed++
					switch status {
					case http.StatusOK:
						batch.Succeeded++
					case http.StatusTooManyRequests:
						batch.RateLimited++
					default:
						batch.Failed++
					}
				}
				g.local.mu.Unlock()
			}
		})
	}
	interval := time.Duration(batch.IntervalMS) * time.Millisecond
send:
	for index := range batch.Total {
		if index > 0 && interval > 0 {
			timer := time.NewTimer(interval)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				break send
			}
		}
		select {
		case jobs <- struct{}{}:
		case <-ctx.Done():
			break send
		}
	}
	close(jobs)
	workers.Wait()
	g.local.mu.Lock()
	defer g.local.mu.Unlock()
	batch.State = "finished"
	if ctx.Err() != nil {
		batch.State = "cancelled"
	}
}

func (g *Gateway) batchRequest(ctx context.Context, baseURL, authorization string, body []byte) int {
	resp, err := g.postCompletion(ctx, baseURL, authorization, body)
	if err != nil {
		return 0
	}
	defer resp.Body.Close()
	if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		return 0
	}
	return resp.StatusCode
}
