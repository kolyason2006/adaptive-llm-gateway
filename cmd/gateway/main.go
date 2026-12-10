package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"llm-gateway/internal/gateway"
)

func main() {
	configPath := flag.String("config", "config/local.json", "JSON configuration path")
	listen := flag.String("listen", "127.0.0.1:8080", "listen address")
	cert := flag.String("tls-cert", "", "TLS certificate PEM file")
	key := flag.String("tls-key", "", "TLS private key PEM file")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	if (*cert == "") != (*key == "") {
		logger.Error("startup_failed", "error", "set both -tls-cert and -tls-key")
		os.Exit(1)
	}
	cfg, err := gateway.LoadConfig(*configPath)
	if err != nil {
		logger.Error("startup_failed", "error", err)
		os.Exit(1)
	}
	handler, err := gateway.New(cfg, os.Getenv("GATEWAY_TOKEN"), logger)
	if err != nil {
		logger.Error("startup_failed", "error", err)
		os.Exit(1)
	}
	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		logger.Error("startup_failed", "error", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	otlpEnabled := os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") != "" || os.Getenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT") != ""
	if otlpEnabled {
		shutdown, err := handler.EnableTelemetry(ctx)
		if err != nil {
			logger.Error("telemetry_start_failed", "error", err)
			os.Exit(1)
		}
		defer func() {
			deadline, cancel := context.WithTimeout(context.Background(), 4*time.Second)
			defer cancel()
			_ = shutdown(deadline)
		}()
	}
	address := listener.Addr().(*net.TCPAddr)
	host := address.IP.String()
	if address.IP.IsUnspecified() {
		host = "127.0.0.1"
	}
	scheme := "http"
	if *cert != "" {
		scheme = "https"
	}
	baseURL := scheme + "://" + net.JoinHostPort(host, strconv.Itoa(address.Port))
	defer handler.StartLocal(ctx, baseURL, os.Getenv("GATEWAY_REDIS_ADDR"), os.Getenv("GATEWAY_QDRANT_URL"))()

	server := &http.Server{
		Handler: handler, ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 10 * time.Second,
		WriteTimeout: max(22*time.Second, time.Duration(cfg.TotalTimeoutMS)*time.Millisecond+12*time.Second), IdleTimeout: 60 * time.Second, MaxHeaderBytes: 16 * 1024,
	}
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), server.WriteTimeout+time.Second)
		defer cancel()
		_ = server.Shutdown(shutdown)
	}()

	logger.Info("listening", "address", listener.Addr().String(), "tls", *cert != "")
	if *cert != "" {
		err = server.ServeTLS(listener, *cert, *key)
	} else {
		err = server.Serve(listener)
	}
	if !errors.Is(err, http.ErrServerClosed) {
		logger.Error("server_failed", "error", err)
		os.Exit(1)
	}
	<-drained
}
