package gateway

import (
	"context"
	"errors"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
)

type telemetry struct {
	load        metric.Int64Gauge
	inFlight    metric.Int64Gauge
	serviceUp   metric.Int64Gauge
	attempts    metric.Int64Counter
	rateLimited metric.Int64Counter
	duration    metric.Float64Histogram
}

func (g *Gateway) EnableTelemetry(ctx context.Context) (func(context.Context) error, error) {
	exporter, err := otlpmetrichttp.New(ctx, otlpmetrichttp.WithTimeout(3*time.Second))
	if err != nil {
		return nil, err
	}
	provider := sdkmetric.NewMeterProvider(
		sdkmetric.WithResource(resource.NewSchemaless(attribute.String("service.name", "llm-gateway"))),
		sdkmetric.WithReader(sdkmetric.NewPeriodicReader(exporter, sdkmetric.WithInterval(time.Second))),
	)
	meter := provider.Meter("llm-gateway")
	load, loadErr := meter.Int64Gauge("llm_inference_active", metric.WithDescription("Requests in progress at the inference endpoint, including its queue and direct traffic; -1 if unavailable"))
	inFlight, inFlightErr := meter.Int64Gauge("llm_gateway_active", metric.WithDescription("Inference attempts currently in progress through the gateway"))
	serviceUp, serviceErr := meter.Int64Gauge("llm_dependency_up")
	attempts, attemptsErr := meter.Int64Counter("llm_gateway_attempts")
	rateLimited, limitedErr := meter.Int64Counter("llm_gateway_rate_limited")
	duration, durationErr := meter.Float64Histogram("llm_gateway_attempt_duration", metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(.05, .1, .25, .5, 1, 2, 4, 8, 15, 30, 60))
	if err := errors.Join(loadErr, inFlightErr, serviceErr, attemptsErr, limitedErr, durationErr); err != nil {
		_ = provider.Shutdown(ctx)
		return nil, err
	}
	g.telemetry = &telemetry{load: load, inFlight: inFlight, serviceUp: serviceUp, attempts: attempts, duration: duration, rateLimited: rateLimited}
	rateLimited.Add(ctx, 0)
	return provider.Shutdown, nil
}

func (t *telemetry) recordAttempt(model, server string, result outcome, duration time.Duration) {
	ctx := context.Background()
	attrs := metric.WithAttributes(attribute.String("model", model), attribute.String("backend", server),
		attribute.String("outcome", string(result)))
	t.attempts.Add(ctx, 1, attrs)
	t.duration.Record(ctx, duration.Seconds(), attrs)
}

func (g *Gateway) recordLoad(ctx context.Context) {
	if g.telemetry == nil {
		return
	}
	now := time.Now()
	for _, pool := range g.ordered {
		for _, server := range pool.metrics(now).Servers {
			attrs := metric.WithAttributes(attribute.String("model", pool.id), attribute.String("backend", server.ID))
			g.telemetry.inFlight.Record(ctx, int64(server.Active), attrs)
			load := int64(-1)
			if server.InferenceActive != nil {
				load = int64(*server.InferenceActive)
			}
			g.telemetry.load.Record(ctx, load, attrs)
		}
	}
}
