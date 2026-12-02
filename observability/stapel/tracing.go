package stapelobservability

import (
	"context"
	"os"
	"strconv"

	"github.com/TraumTech/stapel-go/observability"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

const defaultTraceSampleRate = 1.0

func traceSampleRateFromEnv() float64 {
	s := os.Getenv(EnvTraceSampleRate)
	if s == "" {
		return defaultTraceSampleRate
	}
	rate, err := strconv.ParseFloat(s, 64)
	if err != nil || rate < 0 || rate > 1 {
		return defaultTraceSampleRate
	}
	return rate
}

// newTracerProvider создаёт TracerProvider с OTLP gRPC exporter.
// Конфигурация читается из переменных окружения OBSERVABILITY_OTLP_GRPC_*.
// Если переменные не заданы, используются стандартные OTel env vars как fallback.
func newTracerProvider(serviceName, environment string, sampleRate float64, coords coordinates) (*sdktrace.TracerProvider, error) {
	ctx := context.Background()

	var exporterOpts []otlptracegrpc.Option

	if endpoint := os.Getenv(EnvOTLPGRPCEndpoint); endpoint != "" {
		exporterOpts = append(exporterOpts, otlptracegrpc.WithEndpoint(endpoint))
	}

	if os.Getenv(EnvOTLPGRPCInsecure) == "true" {
		exporterOpts = append(exporterOpts, otlptracegrpc.WithInsecure())
	}

	if headers := os.Getenv(EnvOTLPGRPCHeaders); headers != "" {
		exporterOpts = append(exporterOpts, otlptracegrpc.WithHeaders(parseHeaders(headers)))
	}

	exporter, err := otlptracegrpc.New(ctx, exporterOpts...)
	if err != nil {
		return nil, err
	}

	res, err := resource.New(ctx,
		resource.WithAttributes(append(
			coords.traceAttributes(),
			attribute.String("service.name", serviceName),
			attribute.String("deployment.environment", environment),
		)...),
	)
	if err != nil {
		return nil, err
	}

	sampler := sdktrace.ParentBased(sdktrace.TraceIDRatioBased(sampleRate))

	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter),
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sampler),
	)

	otel.SetTracerProvider(tp)

	return tp, nil
}

// setupPropagation настраивает глобальную пропагацию trace context (W3C
// traceparent + baggage). Не зависит от того, кто создал трейсер, поэтому
// вызывается из New всегда — в том числе при WithTracer. otelPropagator
// читает otel.GetTextMapPropagator() при каждом вызове, так что установленный
// позже пользовательский propagator будет подхвачен.
func setupPropagation() {
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))
	observability.SetPropagator(&otelPropagator{})
}

// otelPropagator адаптирует глобальный OTel TextMapPropagator к observability.Propagator.
// observability.TextMapCarrier и propagation.TextMapCarrier имеют идентичные сигнатуры,
// поэтому carrier передаётся напрямую благодаря structural typing Go.
type otelPropagator struct{}

func (p *otelPropagator) Extract(ctx context.Context, carrier observability.TextMapCarrier) context.Context {
	return otel.GetTextMapPropagator().Extract(ctx, carrier)
}

func (p *otelPropagator) Inject(ctx context.Context, carrier observability.TextMapCarrier) {
	otel.GetTextMapPropagator().Inject(ctx, carrier)
}

// parseHeaders разбирает строку заголовков формата "key=value,key2=value2".
func parseHeaders(raw string) map[string]string {
	headers := make(map[string]string)
	for _, pair := range splitTrimmed(raw, ',') {
		k, v, ok := splitOnce(pair, '=')
		if ok && k != "" {
			headers[k] = v
		}
	}
	return headers
}

func splitTrimmed(s string, sep byte) []string {
	var parts []string
	for len(s) > 0 {
		i := 0
		for i < len(s) && s[i] != sep {
			i++
		}
		part := trimSpace(s[:i])
		if part != "" {
			parts = append(parts, part)
		}
		if i < len(s) {
			s = s[i+1:]
		} else {
			break
		}
	}
	return parts
}

func splitOnce(s string, sep byte) (string, string, bool) {
	for i := 0; i < len(s); i++ {
		if s[i] == sep {
			return trimSpace(s[:i]), trimSpace(s[i+1:]), true
		}
	}
	return s, "", false
}

func trimSpace(s string) string {
	for len(s) > 0 && s[0] == ' ' {
		s = s[1:]
	}
	for len(s) > 0 && s[len(s)-1] == ' ' {
		s = s[:len(s)-1]
	}
	return s
}
