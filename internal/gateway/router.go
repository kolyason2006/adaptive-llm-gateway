package gateway

import (
	"os"
	"sync"
	"time"

	"llm-gateway/internal/inference"
)

type outcome string

const (
	success     outcome = "success"
	timeout     outcome = "timeout"
	unavailable outcome = "unavailable"
	invalid     outcome = "invalid_response"
	rejected    outcome = "upstream_rejected"
	interrupted outcome = "interrupted"
	cancelled   outcome = "cancelled"
)

func (o outcome) temporary() bool {
	return o == timeout || o == unavailable
}

type backend struct {
	config      ServerConfig
	active      int
	requests    uint64
	errors      uint64
	successes   uint64
	latency     float64 // EWMA in nanoseconds
	measured    bool
	failures    int
	blockedTill time.Time
	probing     bool
	generation  uint64
	load        inference.Load
}

type modelPool struct {
	id      string
	mu      sync.Mutex
	servers []*backend
	next    int // Next index for round-robin tie breaking.
}

type attempt struct {
	server     *backend
	generation uint64
	probe      bool
}

func newPool(model ModelConfig) *modelPool {
	pool := &modelPool{id: model.ID}
	for _, config := range model.Servers {
		if config.APIKeyEnv != "" {
			config.key = os.Getenv(config.APIKeyEnv)
		}
		pool.servers = append(pool.servers, &backend{config: config})
	}
	return pool
}

func (p *modelPool) reserve(now time.Time, exclude *backend) *attempt {
	p.mu.Lock()
	defer p.mu.Unlock()

	recovery, cold, measured, least := -1, -1, -1, -1
	var bestScore float64
	observed, lowestLoad := -1, 0
	for offset := range p.servers {
		index := (p.next + offset) % len(p.servers)
		server := p.servers[index]
		if server == exclude || server.probing {
			continue
		}
		if !server.blockedTill.IsZero() {
			if !now.Before(server.blockedTill) && recovery == -1 {
				recovery = index
			}
			continue
		}
		if server.loadFresh(now) {
			load := max(server.load.Active, server.active)
			if observed == -1 || load < lowestLoad {
				observed, lowestLoad = index, load
			}
		}
		if least == -1 || server.active < p.servers[least].active {
			least = index
		}
		if !server.measured {
			if server.active == 0 && cold == -1 {
				cold = index
			}
			continue
		}
		score := server.latency * float64(server.active+1)
		if measured == -1 || score < bestScore {
			measured, bestScore = index, score
		}
	}
	// Recovery gets a single reserved slot. A new server gets an initial
	// measurement before measured servers compete by their scores.
	for _, index := range []int{recovery, observed, cold, measured, least} {
		if index == -1 {
			continue
		}
		server := p.servers[index]
		probe := index == recovery
		server.probing = probe
		server.active++
		server.requests++
		p.next = (index + 1) % len(p.servers)
		return &attempt{server: server, generation: server.generation, probe: probe}
	}
	return nil
}

func (p *modelPool) finish(a *attempt, result outcome, elapsed time.Duration, now time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()

	server := a.server
	server.active--
	if result == success {
		server.successes++
		if server.measured {
			server.latency = 0.8*server.latency + 0.2*float64(elapsed)
		} else {
			server.measured = true
			server.latency = float64(elapsed)
		}
	} else {
		server.errors++
	}

	// A request dispatched before the circuit opened cannot change its new state.
	if a.generation != server.generation {
		return
	}
	if a.probe {
		server.probing = false
		switch result {
		case success:
			server.blockedTill = time.Time{}
			server.failures = 0
		case cancelled:
			// The client left. Leave the recovery check available for the next request.
		default:
			server.blockedTill = now.Add(Cooldown)
		}
		return
	}

	switch {
	case result.temporary():
		server.failures++
		if server.failures == 2 {
			server.blockedTill = now.Add(Cooldown)
			server.generation++
		}
	case result != cancelled:
		server.failures = 0
	}
}

func (b *backend) loadFresh(now time.Time) bool {
	return b.load.Active >= 0 && !b.load.At.After(now) && now.Sub(b.load.At) <= inference.MaxSampleAge
}

type serverMetrics struct {
	ID               string   `json:"id"`
	State            string   `json:"state"`
	Requests         uint64   `json:"requests"`
	Errors           uint64   `json:"errors"`
	Successes        uint64   `json:"successes"`
	Active           int      `json:"active"`
	LoadMonitored    bool     `json:"load_monitored,omitempty"`
	InferenceActive  *int     `json:"inference_active,omitempty"`
	LatencyMS        *float64 `json:"latency_ms"`
	ConsecutiveFails int      `json:"consecutive_temporary_errors"`
}

type modelMetrics struct {
	ID      string          `json:"id"`
	Servers []serverMetrics `json:"servers"`
}

func (p *modelPool) metrics(now time.Time) modelMetrics {
	p.mu.Lock()
	defer p.mu.Unlock()

	model := modelMetrics{ID: p.id}
	for _, server := range p.servers {
		item := serverMetrics{
			ID: server.config.ID, Requests: server.requests, Errors: server.errors,
			Successes: server.successes, Active: server.active, ConsecutiveFails: server.failures,
			State: "available", LoadMonitored: server.config.LoadURL != "",
		}
		if server.loadFresh(now) {
			active := server.load.Active
			item.InferenceActive = &active
		}
		if server.measured {
			ms := server.latency / float64(time.Millisecond)
			item.LatencyMS = &ms
		}
		switch {
		case server.probing:
			item.State = "probing"
		case now.Before(server.blockedTill):
			item.State = "cooldown"
		case !server.blockedTill.IsZero():
			item.State = "awaiting_probe"
		}
		model.Servers = append(model.Servers, item)
	}
	return model
}
