package observabilityriver

import (
	"context"

	"github.com/riverqueue/river/rivertype"

	"github.com/TraumTech/stapel-go/observability"
)

// messagingSystem — значение атрибута messaging.system для спанов River.
const messagingSystem = "river"

// tracingCollector создаёт и завершает спаны для insert/work операций.
type tracingCollector struct {
	tracer observability.Tracer
}

func newTracingCollector(tracer observability.Tracer) *tracingCollector {
	return &tracingCollector{tracer: tracer}
}

// startInsert открывает спан вставки задач (SpanKindProducer). kind непустой,
// если все задачи батча одного типа, иначе спан описывает разнотипный батч.
func (t *tracingCollector) startInsert(ctx context.Context, kind string, count int) (context.Context, observability.Span) {
	name := "river insert"
	if kind != "" {
		name = "river insert " + kind
	}
	ctx, span := t.tracer.Start(ctx, name, observability.WithSpanKind(observability.SpanKindProducer))
	span.SetAttributes(
		observability.String("messaging.system", messagingSystem),
		observability.String("messaging.operation", "insert"),
		observability.Int("messaging.batch.size", count),
	)
	if kind != "" {
		span.SetAttributes(observability.String("river.kind", kind))
	}
	return ctx, span
}

// startWork открывает спан обработки задачи (SpanKindConsumer).
func (t *tracingCollector) startWork(ctx context.Context, job *rivertype.JobRow) (context.Context, observability.Span) {
	ctx, span := t.tracer.Start(ctx, "river work "+job.Kind, observability.WithSpanKind(observability.SpanKindConsumer))
	span.SetAttributes(
		observability.String("messaging.system", messagingSystem),
		observability.String("messaging.operation", "work"),
		observability.String("river.kind", job.Kind),
		observability.String("river.queue", job.Queue),
		observability.Int64("river.job_id", job.ID),
		observability.Int("river.attempt", job.Attempt),
		observability.Int("river.max_attempts", job.MaxAttempts),
	)
	return ctx, span
}

func (t *tracingCollector) end(span observability.Span, err error) {
	if err != nil {
		span.RecordError(err)
		span.SetStatus(observability.SpanStatusError, err.Error())
	} else {
		span.SetStatus(observability.SpanStatusOK, "")
	}
	span.End()
}
