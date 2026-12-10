// Command check verifies the behavior of a running demonstration stand.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

const payload = `{"model":"demo","messages":[{"role":"user","content":"Проверка шлюза"}]}`

type counters struct {
	ID        string   `json:"id"`
	State     string   `json:"state"`
	Requests  int      `json:"requests"`
	Errors    int      `json:"errors"`
	Successes int      `json:"successes"`
	Active    int      `json:"active"`
	LatencyMS *float64 `json:"latency_ms"`
}

type stand struct {
	base  string
	token string
	http  *http.Client
}

func main() {
	base := flag.String("url", "http://127.0.0.1:8080", "gateway base URL")
	scenario := flag.String("scenario", "load", "load, recovery or ready")
	flag.Parse()
	log.SetFlags(0)
	s := stand{
		base: strings.TrimRight(*base, "/"), token: os.Getenv("GATEWAY_TOKEN"),
		http: &http.Client{Timeout: 12 * time.Second},
	}
	if *scenario == "ready" {
		resp, err := (&http.Client{Timeout: 500 * time.Millisecond}).Get(s.base + "/health/ready")
		if err != nil {
			log.Fatal("readiness check failed")
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			log.Fatal("service is not ready")
		}
		return
	}
	if s.token == "" {
		log.Fatal("set GATEWAY_TOKEN")
	}
	ready, err := s.waitReady()
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("Gateway ready in %.3f s from first readiness check\n", ready.Seconds())
	switch *scenario {
	case "load":
		err = s.load()
	case "recovery":
		err = s.recovery()
	default:
		err = fmt.Errorf("unknown scenario %q", *scenario)
	}
	if err != nil {
		log.Fatal(err)
	}
}

func (s stand) waitReady() (time.Duration, error) {
	start := time.Now()
	client := &http.Client{Timeout: 250 * time.Millisecond}
	for time.Since(start) < 30*time.Second {
		resp, err := client.Get(s.base + "/health/ready")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return time.Since(start), nil
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	return 0, fmt.Errorf("gateway readiness exceeded 30 s")
}

func (s stand) call(method, path, token, payload string, dest any) (http.Header, error) {
	req, err := http.NewRequest(method, s.base+path, strings.NewReader(payload))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := s.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("%s %s returned HTTP %d", method, path, resp.StatusCode)
	}
	err = json.NewDecoder(io.LimitReader(resp.Body, 64*1024)).Decode(dest)
	return resp.Header, err
}

func (s stand) chat() (time.Duration, float64, string, error) {
	var response struct {
		Model   string `json:"model"`
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	start := time.Now()
	header, err := s.call("POST", "/v1/chat/completions", s.token, payload, &response)
	elapsed := time.Since(start)
	if err != nil {
		return 0, 0, "", err
	}
	if response.Model != "demo" || len(response.Choices) != 1 || header.Get("X-Request-ID") == "" {
		return 0, 0, "", fmt.Errorf("invalid chat response")
	}
	content := response.Choices[0].Message.Content
	if content != "[mock-a] Проверка шлюза" && content != "[mock-b] Проверка шлюза" {
		return 0, 0, "", fmt.Errorf("unexpected response from mock")
	}
	timing, ok := strings.CutPrefix(header.Get("Server-Timing"), "upstream;dur=")
	upstream, err := strconv.ParseFloat(timing, 64)
	if !ok || err != nil || math.IsNaN(upstream) || math.IsInf(upstream, 0) || upstream <= 0 {
		return 0, 0, "", fmt.Errorf("invalid upstream timing")
	}
	return elapsed, upstream, content, nil
}

func (s stand) metrics() (map[string]counters, error) {
	var payload struct {
		Models []struct {
			ID      string     `json:"id"`
			Servers []counters `json:"servers"`
		} `json:"models"`
	}
	_, err := s.call("GET", "/metrics", s.token, "", &payload)
	if err != nil {
		return nil, err
	}
	for _, model := range payload.Models {
		if model.ID == "demo" && len(model.Servers) == 2 {
			servers := make(map[string]counters)
			for _, server := range model.Servers {
				servers[server.ID] = server
			}
			if servers["mock-a"].ID != "" && servers["mock-b"].ID != "" {
				return servers, nil
			}
		}
	}
	return nil, fmt.Errorf("expected mock-a and mock-b in metrics")
}

func (s stand) load() error {
	const requests, workers = 200, 10
	before, err := s.metrics()
	if err != nil {
		return err
	}
	type result struct {
		elapsed  float64
		overhead float64
		err      error
	}
	results := make(chan result, requests)
	var group sync.WaitGroup
	for range workers {
		group.Go(func() {
			for range requests / workers {
				elapsed, upstream, _, err := s.chat()
				ms := float64(elapsed) / float64(time.Millisecond)
				results <- result{ms, math.Max(0, ms-upstream), err}
			}
		})
	}
	group.Wait()
	close(results)
	var overhead, elapsed []float64
	var firstError error
	for r := range results {
		if r.err != nil {
			if firstError == nil {
				firstError = r.err
			}
			continue
		}
		overhead = append(overhead, r.overhead)
		elapsed = append(elapsed, r.elapsed)
	}
	if len(overhead) != requests {
		return fmt.Errorf("%d/%d successful; first error: %w", len(overhead), requests, firstError)
	}
	slices.Sort(overhead)
	slices.Sort(elapsed)
	index := int(math.Ceil(0.95*requests)) - 1
	fmt.Printf("%d/%d successful, concurrency %d, p95 total %.3f ms, p95 overhead %.3f ms (limit 100 ms)\n",
		len(overhead), requests, workers, elapsed[index], overhead[index])
	if overhead[index] > 100 {
		return fmt.Errorf("p95 overhead exceeds limit")
	}
	after, err := s.metrics()
	if err != nil {
		return err
	}
	total := 0
	for _, id := range []string{"mock-a", "mock-b"} {
		prev, current := before[id], after[id]
		delta := current.Requests - prev.Requests
		if delta <= 0 || current.Errors != prev.Errors || current.Active != 0 || current.LatencyMS == nil {
			return fmt.Errorf("unexpected server metrics: %+v", current)
		}
		total += delta
		fmt.Printf("%s: %d requests, EWMA %.3f ms\n", id, delta, *current.LatencyMS)
	}
	if total != requests {
		return fmt.Errorf("expected %d upstream requests, got %d", requests, total)
	}
	return nil
}

func (s stand) recovery() error {
	before, err := s.metrics()
	if err != nil {
		return err
	}
	if before["mock-a"].Requests != 0 || before["mock-b"].Requests != 0 {
		return fmt.Errorf("start the recovery scenario on a fresh stand")
	}
	for range 3 {
		_, _, content, err := s.chat()
		if err != nil {
			return err
		}
		if !strings.HasPrefix(content, "[mock-b]") {
			return fmt.Errorf("expected failover to mock-b")
		}
	}
	after, err := s.metrics()
	if err != nil {
		return err
	}
	a, b := after["mock-a"], after["mock-b"]
	if a.State != "cooldown" || a.Requests != 2 || a.Errors != 2 || a.Active != 0 ||
		b.Requests != 3 || b.Successes != 3 || b.Active != 0 {
		return fmt.Errorf("wrong metrics during cooldown: %+v", after)
	}
	fmt.Println("Two failures on mock-a, then cooldown. All three client requests succeeded via mock-b.")
	deadline := time.Now().Add(12 * time.Second)
	for time.Now().Before(deadline) {
		current, err := s.metrics()
		if err != nil {
			return err
		}
		if current["mock-a"].State == "awaiting_probe" {
			_, _, content, err := s.chat()
			if err != nil {
				return err
			}
			verified, err := s.metrics()
			if err != nil {
				return err
			}
			a := verified["mock-a"]
			if !strings.HasPrefix(content, "[mock-a]") || a.State != "available" ||
				a.Requests != 3 || a.Successes != 1 || a.Errors != 2 || a.Active != 0 || a.LatencyMS == nil {
				return fmt.Errorf("failed recovery probe: %+v", a)
			}
			fmt.Println("After 10 s, one probe succeeded and mock-a returned to available.")
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("mock-a did not leave cooldown")
}
