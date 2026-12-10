package gateway

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"testing"
	"time"
)

func TestLoadBatchSupportsPacingAndBothTargets(t *testing.T) {
	cfg := testConfig()
	cfg.Models[0].Servers[0].LoadURL = "http://a/health/load"
	g := newTestGateway(t, cfg, io.Discard)
	type sent struct {
		at    time.Time
		host  string
		token string
		model string
	}
	calls := make(chan sent, 4)
	g.client.Transport = transportFunc(func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodGet {
			return mockReply(404, ""), nil
		}
		var payload chatRequest
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			t.Error(err)
		}
		calls <- sent{time.Now(), r.URL.Host, r.Header.Get("Authorization"), payload.Model}
		if r.URL.Host == "gateway" {
			return mockReply(http.StatusTooManyRequests, ""), nil
		}
		return mockReply(http.StatusOK, validReply), nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	stop := g.StartLocal(ctx, "http://gateway", "", "")
	t.Cleanup(func() {
		cancel()
		stop()
	})

	for _, tc := range []struct {
		backend, host, token, model string
		want429                     int
	}{
		{"", "gateway", "Bearer " + userTestToken, "demo", 2},
		{"a", "a", "", "model-a", 0},
	} {
		body, _ := json.Marshal(map[string]any{
			"model": "demo", "backend": tc.backend, "interval_ms": 30, "total": 2, "parallel": 2,
			"request": json.RawMessage(`{"messages":[{"role":"user","content":"Привет"}]}`),
		})
		start := request(g, "POST", "/local/load", userTestToken, string(body))
		if start.Code != 202 {
			t.Fatalf("batch start = %d %s", start.Code, start.Body)
		}
		var last time.Time
		for range 2 {
			select {
			case call := <-calls:
				if call.host != tc.host || call.token != tc.token || call.model != tc.model ||
					(!last.IsZero() && call.at.Sub(last) < 20*time.Millisecond) {
					t.Fatalf("unexpected batch call: %+v, previous call at %s", call, last)
				}
				last = call.at
			case <-time.After(time.Second):
				t.Fatal("expected a batch call")
			}
		}

		timeout := time.Now().Add(time.Second)
		for {
			status := request(g, "GET", "/local/status", userTestToken, "")
			var result struct{ Batches []batchStatus }
			if err := json.Unmarshal(status.Body.Bytes(), &result); err != nil {
				t.Fatal(err)
			}
			finished := false
			for _, b := range result.Batches {
				if b.Backend == tc.backend && b.State == "finished" {
					finished = true
					if b.Completed != 2 || b.RateLimited != tc.want429 || b.Succeeded != 2-tc.want429 || b.Failed != 0 {
						t.Fatalf("wrong batch counts: %+v", b)
					}
				}
			}
			if finished {
				break
			}
			if time.Now().After(timeout) {
				t.Fatal("batch did not finish")
			}
			time.Sleep(time.Millisecond)
		}
	}
}
