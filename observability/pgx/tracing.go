package observabilitypgx

import (
	"context"

	"github.com/TraumTech/stapel-go/observability"
)

// tracingCollector creates and ends spans for pgx operations.
type tracingCollector struct {
	tracer observability.Tracer
}

func newTracingCollector(tracer observability.Tracer) *tracingCollector {
	return &tracingCollector{tracer: tracer}
}

func (t *tracingCollector) start(ctx context.Context, name, operation string) (context.Context, observability.Span) {
	ctx, span := t.tracer.Start(ctx, "postgresql "+name, observability.WithSpanKind(observability.SpanKindClient))

	span.SetAttributes(
		observability.String("db.system", "postgresql"),
		observability.String("db.operation", operation),
	)

	return ctx, span
}

func (t *tracingCollector) end(span observability.Span, err error) {
	if isFailure(err) {
		span.RecordError(err)
		span.SetStatus(observability.SpanStatusError, err.Error())
	} else {
		span.SetStatus(observability.SpanStatusOK, "")
	}

	span.End()
}
