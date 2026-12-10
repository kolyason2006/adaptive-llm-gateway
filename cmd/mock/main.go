package main

import (
	"encoding/json"
	"flag"
	"log"
	"net/http"
	"time"
)

func main() {
	listen := flag.String("listen", "127.0.0.1:8081", "listen address")
	name := flag.String("name", "mock-a", "name included in responses")
	model := flag.String("model", "demo-instruct-a", "upstream model name")
	delay := flag.Duration("delay", 100*time.Millisecond, "response delay")
	status := flag.Int("status", http.StatusOK, "HTTP status until recovery")
	recoverAfter := flag.Duration("recover-after", 0, "time since launch before returning HTTP 200; 0 disables recovery")
	flag.Parse()
	if *delay < 0 || *status < 200 || *status > 599 || *recoverAfter < 0 {
		log.Fatal("invalid mock settings")
	}

	start := time.Now()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health/ready", func(w http.ResponseWriter, r *http.Request) {
		write(w, http.StatusOK, map[string]string{"status": "ready"})
	})
	mux.HandleFunc("POST /v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		var input struct {
			Model    string `json:"model"`
			Messages []struct {
				Content string `json:"content"`
			} `json:"messages"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 2*1024*1024)).Decode(&input); err != nil ||
			input.Model != *model || len(input.Messages) == 0 {
			write(w, http.StatusBadRequest, map[string]string{"error": "invalid request for mock model"})
			return
		}
		timer := time.NewTimer(*delay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-r.Context().Done():
			return
		}
		if *status != http.StatusOK && (*recoverAfter == 0 || time.Since(start) < *recoverAfter) {
			write(w, *status, map[string]string{"error": "simulated HTTP failure"})
			return
		}
		last := input.Messages[len(input.Messages)-1].Content
		write(w, http.StatusOK, map[string]any{
			"model": *model,
			"choices": []any{map[string]any{
				"index": 0, "finish_reason": "stop",
				"message": map[string]string{"role": "assistant", "content": "[" + *name + "] " + last},
			}},
		})
	})

	server := &http.Server{Addr: *listen, Handler: mux, ReadHeaderTimeout: 3 * time.Second}
	log.Printf("%s listening on %s", *name, *listen)
	log.Fatal(server.ListenAndServe())
}

func write(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
