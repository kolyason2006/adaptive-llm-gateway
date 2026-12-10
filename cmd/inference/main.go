package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"llm-gateway/internal/inference"
)

func main() {
	listen := flag.String("listen", "127.0.0.1:11441", "public inference address")
	upstream := flag.String("upstream", "http://127.0.0.1:11451", "Ollama address")
	id := flag.String("id", "inference-a", "inference ID")
	flag.Parse()

	target, err := url.Parse(*upstream)
	if err != nil || target.Host == "" || target.Scheme != "http" {
		log.Fatal("expected an HTTP Ollama address")
	}
	proxy := &httputil.ReverseProxy{
		Rewrite: func(req *httputil.ProxyRequest) {
			req.SetURL(target)
		},
		FlushInterval: -1,
	}
	var active atomic.Int64
	snapshot := func() inference.Load {
		return inference.Load{Active: int(active.Load()), At: time.Now()}
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if address := os.Getenv("GATEWAY_REDIS_ADDR"); address != "" {
		client := redis.NewClient(&redis.Options{Addr: address, ContextTimeoutEnabled: true, MaxRetries: -1})
		defer client.Close()
		go publishLoad(ctx, client, *id, snapshot)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /health/load", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(snapshot())
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			switch r.URL.Path {
			case "/api/chat", "/api/generate", "/api/embed", "/api/embeddings",
				"/v1/chat/completions", "/v1/completions", "/v1/embeddings", "/v1/responses":
				active.Add(1)
				defer active.Add(-1)
			}
		}
		proxy.ServeHTTP(w, r)
	})
	server := &http.Server{Addr: *listen, Handler: mux, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 90 * time.Second}
	go func() {
		<-ctx.Done()
		_ = server.Close()
	}()
	log.Printf("%s: %s → %s", *id, *listen, target)
	if err := server.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}

func publishLoad(ctx context.Context, client *redis.Client, id string, snapshot func() inference.Load) {
	ticker := time.NewTicker(inference.SampleInterval)
	defer ticker.Stop()
	for {
		data, _ := json.Marshal(snapshot())
		deadline, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
		_ = client.Set(deadline, inference.RedisKey(id), data, 2*time.Second).Err()
		cancel()
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
