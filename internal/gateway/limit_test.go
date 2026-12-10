package gateway

import (
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestRateLimiterRefillsWithoutExceedingBurst(t *testing.T) {
	limiter := (rateLimitConfig{RequestsPerSecond: 5, Burst: 2}).limiter()
	now := time.Now()
	for _, step := range []struct {
		offset time.Duration
		allow  bool
	}{
		{0, true}, {0, true}, {0, false},
		{199 * time.Millisecond, false}, {200 * time.Millisecond, true},
		{time.Hour, true}, {time.Hour, true}, {time.Hour, false},
	} {
		ok, retry := limiter.allow(now.Add(step.offset))
		if ok != step.allow || (!ok && retry != 1) {
			t.Fatalf("at %s: allow = %v, retry = %d", step.offset, ok, retry)
		}
	}
	if denied := limiter.status().Denied; denied != 3 {
		t.Fatalf("denied = %d, want 3", denied)
	}
}

func TestRateLimitOnlyAfterAuthenticationAndBeforeUpstream(t *testing.T) {
	cfg := testConfig()
	cfg.RateLimit = rateLimitConfig{RequestsPerSecond: 1, Burst: 1}
	g := newTestGateway(t, cfg, io.Discard)
	attempts := 0
	g.client.Transport = transportFunc(func(r *http.Request) (*http.Response, error) {
		attempts++
		return mockReply(http.StatusOK, validReply), nil
	})
	chat := "/v1/chat/completions"
	if got := request(g, "POST", chat, "", validChat).Code; got != 401 {
		t.Fatalf("anonymous chat = %d", got)
	}
	if got := request(g, "POST", chat, userTestToken, validChat).Code; got != 200 {
		t.Fatalf("first authenticated chat = %d", got)
	}
	limited := request(g, "POST", chat, userTestToken, validChat)
	if limited.Code != http.StatusTooManyRequests || limited.Header().Get("Retry-After") != "1" ||
		!strings.Contains(limited.Body.String(), "rate_limit_exceeded") || attempts != 1 {
		t.Fatalf("rate-limited response: %d %v %s; upstream calls: %d", limited.Code, limited.Header(), limited.Body, attempts)
	}
	metrics := request(g, "GET", "/metrics", userTestToken, "")
	if metrics.Code != 200 || !strings.Contains(metrics.Body.String(), `"rate_limit":{"requests_per_second":1,"burst":1,"denied":1}`) {
		t.Fatalf("unexpected metrics: %d %s", metrics.Code, metrics.Body)
	}
}
