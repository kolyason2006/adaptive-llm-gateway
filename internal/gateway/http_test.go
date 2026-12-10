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
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

const (
	userTestToken = "user-token-for-tests"
	validChat     = `{"model":"demo","messages":[{"role":"system","content":"Правило"},{"role":"assistant","content":"История"},{"role":"user","content":"Привет"}]}`
	validReply    = `{"model":"upstream","choices":[{"message":{"role":"assistant","content":"Ответ"}}]}`
)

type transportFunc func(*http.Request) (*http.Response, error)

func (f transportFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func testConfig() Config {
	pool := testPool()
	cfg := Config{Models: []ModelConfig{{ID: pool.id}}}
	for _, server := range pool.servers {
		cfg.Models[0].Servers = append(cfg.Models[0].Servers, server.config)
	}
	return cfg
}

func newTestGateway(t *testing.T, cfg Config, log io.Writer) *Gateway {
	t.Helper()
	g, err := New(cfg, userTestToken, slog.New(slog.NewJSONHandler(log, nil)))
	if err != nil {
		t.Fatal(err)
	}
	return g
}

func request(g *Gateway, method, path, token, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	g.ServeHTTP(w, r)
	return w
}

func mockReply(code int, payload string) *http.Response {
	return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(payload))}
}

func TestAPIAndValidation(t *testing.T) {
	g := newTestGateway(t, testConfig(), io.Discard)
	g.client.Transport = transportFunc(func(r *http.Request) (*http.Response, error) {
		return mockReply(200, validReply), nil
	})

	tests := []struct {
		name, method, path, token, body, contains string
		code                                      int
	}{
		{"ready", "GET", "/health/ready", "", "", `"ready"`, 200},
		{"list", "GET", "/v1/models", userTestToken, "", `"id":"demo"`, 200},
		{"anonymous list", "GET", "/v1/models", "", "", `"error"`, 401},
		{"anonymous metrics", "GET", "/metrics", "", "", `"error"`, 401},
		{"authenticated metrics", "GET", "/metrics", userTestToken, "", `"latency_ms":null`, 200},
		{"anonymous chat", "POST", "/v1/chat/completions", "", validChat, `"error"`, 401},
		{"wrong method", "GET", "/v1/chat/completions", userTestToken, "", `"error"`, 405},
		{"missing path", "GET", "/missing", "", "", `"error"`, 404},
		{"bad JSON", "POST", "/v1/chat/completions", userTestToken, "{", `"error"`, 400},
		{"bad UTF8", "POST", "/v1/chat/completions", userTestToken, strings.Replace(validChat, "Привет", "\xff", 1), `"error"`, 400},
		{"second JSON", "POST", "/v1/chat/completions", userTestToken, validChat + " {}", `"error"`, 400},
		{"unknown model", "POST", "/v1/chat/completions", userTestToken, strings.Replace(validChat, "demo", "wrong", 1), `"unknown_model"`, 400},
		{"empty history", "POST", "/v1/chat/completions", userTestToken, `{"model":"demo","messages":[]}`, `"error"`, 400},
		{"invalid role", "POST", "/v1/chat/completions", userTestToken, strings.Replace(validChat, "assistant", "tool", 1), `"invalid_message"`, 400},
		{"null content", "POST", "/v1/chat/completions", userTestToken, strings.Replace(validChat, `"Привет"`, "null", 1), `"invalid_message"`, 400},
		{"number content", "POST", "/v1/chat/completions", userTestToken, strings.Replace(validChat, `"Привет"`, "42", 1), `"error"`, 400},
		{"streaming", "POST", "/v1/chat/completions", userTestToken, `{"stream":true,` + validChat[1:], `"stream_not_supported"`, 400},
		{"oversized", "POST", "/v1/chat/completions", userTestToken, validChat + strings.Repeat(" ", maxRequestBytes+1-len(validChat)), `"body_too_large"`, 413},
		{"exact limit", "POST", "/v1/chat/completions", userTestToken, validChat + strings.Repeat(" ", maxRequestBytes-len(validChat)), `"model":"demo"`, 200},
	}
	seen := make(map[string]bool)
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			w := request(g, tc.method, tc.path, tc.token, tc.body)
			if w.Code != tc.code || !strings.Contains(w.Body.String(), tc.contains) || !json.Valid(w.Body.Bytes()) {
				t.Fatalf("want %d and %s; got %d %s", tc.code, tc.contains, w.Code, w.Body)
			}
			if w.Header().Get("Content-Type") != "application/json; charset=utf-8" {
				t.Fatalf("wrong content type: %v", w.Header())
			}
			id := w.Header().Get("X-Request-ID")
			if id == "" || seen[id] {
				t.Fatalf("missing or repeated request ID: %q", id)
			}
			seen[id] = true
		})
	}
}

func TestRewritesModelPreservesHistoryAndKeepsLogsFreeOfSecrets(t *testing.T) {
	var log bytes.Buffer
	cfg := testConfig()
	cfg.Models[0].Servers[0].APIKeyEnv = "GATEWAY_TEST_UPSTREAM_SECRET"
	cfg.Models[0].Servers[0].BaseURL = "https://a/v1"
	t.Setenv("GATEWAY_TEST_UPSTREAM_SECRET", "upstream-key-for-tests")
	g := newTestGateway(t, cfg, &log)
	g.client.Transport = transportFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.String() != "https://a/v1/chat/completions" || r.Header.Get("Authorization") != "Bearer upstream-key-for-tests" {
			t.Fatalf("unexpected upstream request: %s", r.URL)
		}
		var input chatRequest
		var original chatRequest
		_ = json.Unmarshal([]byte(validChat), &original)
		if err := json.NewDecoder(r.Body).Decode(&input); err != nil ||
			input.Model != "model-a" || !reflect.DeepEqual(input.Messages, original.Messages) {
			t.Fatalf("upstream input changed: %+v, %v", input, err)
		}
		return mockReply(200, validReply), nil
	})
	w := request(g, "POST", "/v1/chat/completions", userTestToken, validChat)
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"content":"Ответ"`) || !strings.Contains(w.Body.String(), `"model":"demo"`) {
		t.Fatalf("unexpected result: %d %s", w.Code, w.Body)
	}
	var entry map[string]any
	if err := json.Unmarshal(log.Bytes(), &entry); err != nil || entry["request_id"] != w.Header().Get("X-Request-ID") ||
		entry["server"] != "a" || entry["outcome"] != "success" || entry["duration_ms"] == nil {
		t.Fatalf("invalid log record: %s", &log)
	}
	for _, secret := range []string{userTestToken, "upstream-key-for-tests", "Привет", "Ответ"} {
		if strings.Contains(log.String(), secret) {
			t.Fatal("sensitive data in attempt log")
		}
	}
}

func TestRetryAndResultCodes(t *testing.T) {
	tests := []struct {
		name   string
		first  string
		second string
		code   int
	}{
		{"429 then success", "429", "ok", 200},
		{"500 then success", "500", "ok", 200},
		{"connection failure then success", "connection", "ok", 200},
		{"timeout then success", "timeout", "ok", 200},
		{"temporary then timeout", "429", "timeout", 504},
		{"timeout then temporary", "timeout", "500", 503},
		{"both temporary", "500", "429", 503},
		{"retry receives malformed reply", "500", "malformed", 502},
		{"malformed JSON", "malformed", "", 502},
		{"non-text completion", "nontext", "", 502},
		{"unexpected HTTP status", "upstream400", "", 502},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testConfig()
			cfg.AttemptTimeoutMS = 25
			g := newTestGateway(t, cfg, io.Discard)
			var hosts []string
			g.client.Transport = transportFunc(func(r *http.Request) (*http.Response, error) {
				hosts = append(hosts, r.URL.Host)
				mode := tc.first
				if r.URL.Host == "b" {
					mode = tc.second
				}
				switch mode {
				case "429":
					return mockReply(429, "{}"), nil
				case "500":
					return mockReply(500, "{}"), nil
				case "ok":
					return mockReply(200, validReply), nil
				case "connection":
					return nil, errors.New("connection refused")
				case "timeout":
					<-r.Context().Done()
					return nil, r.Context().Err()
				case "malformed":
					return mockReply(200, "<html>"), nil
				case "nontext":
					return mockReply(200, `{"choices":[{"message":{"content":null}}]}`), nil
				case "upstream400":
					return mockReply(400, "{}"), nil
				default:
					t.Fatalf("unexpected upstream attempt: %s", r.URL)
					return nil, nil
				}
			})
			w := request(g, "POST", "/v1/chat/completions", userTestToken, validChat)
			wantHosts := []string{"a"}
			if tc.second != "" {
				wantHosts = append(wantHosts, "b")
			}
			if w.Code != tc.code || !reflect.DeepEqual(hosts, wantHosts) {
				t.Fatalf("want HTTP %d via %v, got %d via %v: %s", tc.code, wantHosts, w.Code, hosts, w.Body)
			}
			for _, server := range g.ordered[0].metrics(time.Now()).Servers {
				if server.Active != 0 || server.Requests != server.Successes+server.Errors {
					t.Fatalf("wrong metrics: %+v", server)
				}
			}
		})
	}
}

func TestTotalDeadlineLimitsSecondAttempt(t *testing.T) {
	cfg := testConfig()
	cfg.AttemptTimeoutMS = 6000
	g := newTestGateway(t, cfg, io.Discard)
	var deadlines []time.Time
	g.client.Transport = transportFunc(func(r *http.Request) (*http.Response, error) {
		deadline, _ := r.Context().Deadline()
		deadlines = append(deadlines, deadline)
		<-r.Context().Done()
		return nil, r.Context().Err()
	})
	start := time.Now()
	w := request(g, "POST", "/v1/chat/completions", userTestToken, validChat)
	elapsed := time.Since(start)
	if w.Code != 504 || len(deadlines) != 2 || elapsed < 9900*time.Millisecond ||
		elapsed > 11*time.Second || deadlines[1].Sub(deadlines[0]) > 4100*time.Millisecond {
		t.Fatalf("got HTTP %d after %s with deadlines %v", w.Code, elapsed, deadlines)
	}
}

func TestCancelledAttemptReleasesReservation(t *testing.T) {
	g := newTestGateway(t, testConfig(), io.Discard)
	ctx, cancel := context.WithCancel(context.Background())
	g.client.Transport = transportFunc(func(r *http.Request) (*http.Response, error) {
		cancel()
		return nil, r.Context().Err()
	})
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(validChat))
	req.Header.Set("Authorization", "Bearer "+userTestToken)
	g.ServeHTTP(httptest.NewRecorder(), req.WithContext(ctx))
	metrics := g.ordered[0].metrics(time.Now()).Servers[0]
	if metrics.Active != 0 || metrics.Requests != 1 || metrics.Errors != 1 || metrics.ConsecutiveFails != 0 {
		t.Fatalf("invalid cancellation counters: %+v", metrics)
	}
}

func TestConfigValidation(t *testing.T) {
	dir := t.TempDir()
	bad := filepath.Join(dir, "bad.json")
	if err := os.WriteFile(bad, []byte(`{"models":[],"unknown":42}`), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadConfig(bad); err == nil {
		t.Fatal("unknown config field accepted")
	}
	cfg := testConfig()
	cfg.Models[0].Servers[0].BaseURL = "http://user:secret@host/v1"
	if err := cfg.validate(); err == nil || strings.Contains(err.Error(), "secret") {
		t.Fatalf("wrong diagnostic for invalid base URL: %v", err)
	}
	cfg = testConfig()
	cfg.Models[0].Servers[0].APIKeyEnv = "GATEWAY_TEST_MISSING_KEY"
	if err := cfg.validate(); err == nil || !strings.Contains(err.Error(), "use HTTPS") {
		t.Fatalf("insecure URL with upstream key accepted: %v", err)
	}
	cfg.Models[0].Servers[0].BaseURL = "https://a/v1"
	t.Setenv("GATEWAY_TEST_MISSING_KEY", "")
	if err := cfg.validate(); err == nil {
		t.Fatal("missing upstream key accepted")
	}
	cfg = testConfig()
	cfg.Models = append(cfg.Models, cfg.Models[0])
	if err := cfg.validate(); err == nil {
		t.Fatal("duplicate model accepted")
	}
	if _, err := New(testConfig(), "", slog.Default()); err == nil {
		t.Fatal("an empty token was accepted")
	}
}

func TestParallelColdStartReservesBeforeNetwork(t *testing.T) {
	g := newTestGateway(t, testConfig(), io.Discard)
	entered := make(chan string, 10)
	release := make(chan struct{})
	results := make(chan int, 10)
	g.client.Transport = transportFunc(func(r *http.Request) (*http.Response, error) {
		entered <- r.URL.Host
		<-release
		return mockReply(200, validReply), nil
	})
	for range 10 {
		go func() {
			results <- request(g, "POST", "/v1/chat/completions", userTestToken, validChat).Code
		}()
	}
	hosts := make(map[string]int)
	wait := time.NewTimer(2 * time.Second)
	defer wait.Stop()
	for range 10 {
		select {
		case host := <-entered:
			hosts[host]++
		case <-wait.C:
			close(release)
			t.Fatal("parallel requests did not reach upstream")
		}
	}
	active := g.ordered[0].metrics(time.Now()).Servers
	close(release)
	for range 10 {
		if code := <-results; code != 200 {
			t.Errorf("parallel request returned HTTP %d", code)
		}
	}
	if hosts["a"] != 5 || hosts["b"] != 5 || active[0].Active != 5 || active[1].Active != 5 {
		t.Fatalf("unexpected distribution: %v, metrics %+v", hosts, active)
	}
	for _, server := range g.ordered[0].metrics(time.Now()).Servers {
		if server.Active != 0 || server.Successes != 5 || server.Errors != 0 {
			t.Fatalf("invalid final counters: %+v", server)
		}
	}
}

func TestAllServersInCooldown(t *testing.T) {
	g := newTestGateway(t, testConfig(), io.Discard)
	attempts := 0
	g.client.Transport = transportFunc(func(r *http.Request) (*http.Response, error) {
		attempts++
		return mockReply(503, "{}"), nil
	})
	for range 3 {
		w := request(g, "POST", "/v1/chat/completions", userTestToken, validChat)
		if w.Code != 503 {
			t.Fatalf("expected HTTP 503, got %d", w.Code)
		}
	}
	if attempts != 4 {
		t.Fatalf("expected four upstream attempts, got %d", attempts)
	}
	for _, server := range g.ordered[0].metrics(time.Now()).Servers {
		if server.State != "cooldown" || server.Errors != 2 || server.Active != 0 {
			t.Fatalf("invalid cooldown metrics: %+v", server)
		}
	}
}

func TestDashboard(t *testing.T) {
	g := newTestGateway(t, testConfig(), io.Discard)
	w := request(g, "GET", "/", "", "")
	if w.Code != 200 || !strings.Contains(w.Header().Get("Content-Type"), "text/html") ||
		!strings.Contains(w.Body.String(), "LLM Gateway") || strings.Contains(w.Body.String(), userTestToken) {
		t.Fatalf("invalid dashboard response: HTTP %d", w.Code)
	}
}
