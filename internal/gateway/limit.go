package gateway

import (
	"math"
	"net/http"
	"strconv"
	"sync"
	"time"
)

type rateLimitConfig struct {
	RequestsPerSecond int `json:"requests_per_second"`
	Burst             int `json:"burst"`
}

type rateLimiter struct {
	config rateLimitConfig
	mu     sync.Mutex
	last   time.Time
	tokens float64
	denied uint64
}

func (cfg rateLimitConfig) limiter() *rateLimiter {
	if cfg.RequestsPerSecond == 0 {
		return nil
	}
	if cfg.Burst == 0 {
		cfg.Burst = cfg.RequestsPerSecond
	}
	return &rateLimiter{config: cfg, tokens: float64(cfg.Burst)}
}

func (l *rateLimiter) allow(now time.Time) (bool, int) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.last.IsZero() {
		l.last = now
	}
	if elapsed := now.Sub(l.last); elapsed > 0 {
		l.tokens = min(float64(l.config.Burst), l.tokens+elapsed.Seconds()*float64(l.config.RequestsPerSecond))
		l.last = now
	}
	if l.tokens >= 1 {
		l.tokens--
		return true, 0
	}
	l.denied++
	wait := (1 - l.tokens) / float64(l.config.RequestsPerSecond)
	return false, max(1, int(math.Ceil(wait)))
}

type rateLimitStatus struct {
	rateLimitConfig
	Denied uint64 `json:"denied"`
}

func (l *rateLimiter) status() *rateLimitStatus {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return &rateLimitStatus{rateLimitConfig: l.config, Denied: l.denied}
}

func (g *Gateway) permitChat(w http.ResponseWriter, r *http.Request) bool {
	if g.limiter == nil {
		return true
	}
	allowed, retryAfter := g.limiter.allow(time.Now())
	if !allowed {
		if g.telemetry != nil {
			g.telemetry.rateLimited.Add(r.Context(), 1)
		}
		w.Header().Set("Retry-After", strconv.Itoa(retryAfter))
		writeError(w, http.StatusTooManyRequests, "rate_limit_exceeded", "Gateway request rate exceeded")
	}
	return allowed
}
