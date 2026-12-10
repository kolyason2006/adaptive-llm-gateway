package gateway

import (
	"testing"
	"time"

	"llm-gateway/internal/inference"
)

func testPool() *modelPool {
	return newPool(ModelConfig{
		ID: "demo",
		Servers: []ServerConfig{
			{ID: "a", BaseURL: "http://a/v1", UpstreamModel: "model-a"},
			{ID: "b", BaseURL: "http://b/v1", UpstreamModel: "model-b"},
		},
	})
}

func expectServer(t *testing.T, a *attempt, want string) *attempt {
	t.Helper()
	if a == nil || a.server.config.ID != want {
		t.Fatalf("want %s, got %+v", want, a)
	}
	return a
}

func TestColdStartAndEWMA(t *testing.T) {
	p := testPool()
	now := time.Now()
	first := expectServer(t, p.reserve(now, nil), "a")
	second := expectServer(t, p.reserve(now, nil), "b")
	third := expectServer(t, p.reserve(now, nil), "a")
	fourth := expectServer(t, p.reserve(now, nil), "b")
	p.finish(first, success, 50*time.Millisecond, now)
	p.finish(second, success, 80*time.Millisecond, now)
	p.finish(third, success, 100*time.Millisecond, now)
	p.finish(fourth, invalid, 5*time.Millisecond, now)

	metrics := p.metrics(now).Servers
	if *metrics[0].LatencyMS != 60 || *metrics[1].LatencyMS != 80 {
		t.Fatalf("wrong EWMA: %+v", metrics)
	}
	if metrics[0].Active != 0 || metrics[1].Active != 0 || metrics[1].Errors != 1 {
		t.Fatalf("incorrect counters: %+v", metrics)
	}
}

func TestScoreAndEqualScores(t *testing.T) {
	p := testPool()
	now := time.Now()
	for _, item := range []struct {
		id    string
		delay time.Duration
	}{{"a", 50 * time.Millisecond}, {"b", 100 * time.Millisecond}} {
		a := expectServer(t, p.reserve(now, nil), item.id)
		p.finish(a, success, item.delay, now)
	}
	// With one request at A the next scores are tied at 100.
	a := expectServer(t, p.reserve(now, nil), "a")
	b := expectServer(t, p.reserve(now, nil), "b")
	p.finish(b, success, 100*time.Millisecond, now)
	a2 := expectServer(t, p.reserve(now, nil), "a")
	b = expectServer(t, p.reserve(now, nil), "b")
	p.finish(a, success, 50*time.Millisecond, now)
	p.finish(a2, success, 50*time.Millisecond, now)
	p.finish(b, success, 100*time.Millisecond, now)
}

func TestCooldownAndSingleRecoveryProbe(t *testing.T) {
	p := testPool()
	now := time.Now()
	first := expectServer(t, p.reserve(now, nil), "a")
	later := expectServer(t, p.reserve(now, p.servers[1]), "a")
	stale := expectServer(t, p.reserve(now, p.servers[1]), "a")
	p.finish(first, unavailable, time.Millisecond, now)
	p.finish(later, timeout, time.Millisecond, now)
	p.finish(stale, success, time.Millisecond, now.Add(time.Millisecond))

	if a := p.reserve(now.Add(Cooldown-time.Millisecond), p.servers[1]); a != nil {
		t.Fatalf("server returned before cooldown: %+v", a)
	}
	probe := expectServer(t, p.reserve(now.Add(Cooldown), nil), "a")
	if !probe.probe || p.metrics(now.Add(Cooldown)).Servers[0].State != "probing" {
		t.Fatal("expected single recovery probe")
	}
	if duplicate := p.reserve(now.Add(Cooldown), p.servers[1]); duplicate != nil {
		t.Fatalf("concurrent recovery probe: %+v", duplicate)
	}
	p.finish(probe, unavailable, time.Millisecond, now.Add(Cooldown))
	if p.metrics(now.Add(Cooldown)).Servers[0].State != "cooldown" {
		t.Fatal("failed recovery probe should start a new cooldown")
	}
	probe = expectServer(t, p.reserve(now.Add(2*Cooldown), nil), "a")
	p.finish(probe, success, time.Millisecond, now.Add(2*Cooldown))
	m := p.metrics(now.Add(2 * Cooldown)).Servers[0]
	if m.State != "available" || m.Active != 0 || m.ConsecutiveFails != 0 ||
		m.Requests != 5 || m.Errors != 3 || m.Successes != 2 {
		t.Fatalf("incorrect recovery counters: %+v", m)
	}
}

func TestNonTemporaryOutcomeBreaksFailureStreak(t *testing.T) {
	p := testPool()
	now := time.Now()
	for _, result := range []outcome{timeout, invalid, unavailable} {
		a := expectServer(t, p.reserve(now, p.servers[1]), "a")
		p.finish(a, result, time.Millisecond, now)
	}
	m := p.metrics(now).Servers[0]
	if m.State != "available" || m.ConsecutiveFails != 1 {
		t.Fatalf("wrong state after nonconsecutive temporary failures: %+v", m)
	}
}

func TestReserveAccountsForDirectTrafficOnEitherBackend(t *testing.T) {
	pool := testPool()
	now := time.Now()

	for _, loaded := range []int{0, 1} {
		for _, server := range pool.servers {
			server.load = inference.Load{At: now}
		}
		pool.servers[loaded].load.Active = 200
		idle := pool.servers[1-loaded].config.ID
		call := expectServer(t, pool.reserve(now, nil), idle)
		pool.finish(call, success, time.Millisecond, now)
	}
	stale := pool.metrics(now.Add(inference.MaxSampleAge + time.Millisecond))
	for _, server := range stale.Servers {
		if server.InferenceActive != nil {
			t.Fatalf("expired load sample displayed as current: %+v", server)
		}
	}
}
