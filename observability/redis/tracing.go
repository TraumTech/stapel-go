package observabilityredis

import (
	"context"
	"errors"

	"github.com/redis/go-redis/v9"

	"github.com/TraumTech/stapel-go/observability"
)

// tracingCollector создаёт и завершает спаны для Redis команд.
type tracingCollector struct {
	tracer observability.Tracer
}

func newTracingCollector(tracer observability.Tracer) *tracingCollector {
	return &tracingCollector{tracer: tracer}
}

func (t *tracingCollector) start(ctx context.Context, operation string) (context.Context, observability.Span) {
	ctx, span := t.tracer.Start(ctx, "redis "+operation, observability.WithSpanKind(observability.SpanKindClient))

	span.SetAttributes(
		observability.String("db.system", "redis"),
		observability.String("db.operation", operation),
	)

	return ctx, span
}

func (t *tracingCollector) startDial(ctx context.Context, network, addr string) (context.Context, observability.Span) {
	ctx, span := t.tracer.Start(ctx, "redis dial", observability.WithSpanKind(observability.SpanKindClient))

	span.SetAttributes(
		observability.String("db.system", "redis"),
		observability.String("db.operation", "dial"),
		observability.String("network.transport", network),
		observability.String("server.address", addr),
	)

	return ctx, span
}

func (t *tracingCollector) end(span observability.Span, err error) {
	if err != nil && !errors.Is(err, redis.Nil) {
		span.RecordError(err)
		span.SetStatus(observability.SpanStatusError, err.Error())
	} else {
		span.SetStatus(observability.SpanStatusOK, "")
	}

	span.End()
}
