package observabilitymongo

import (
	"context"
	"errors"
	"sync"

	"go.mongodb.org/mongo-driver/event"

	"github.com/TraumTech/stapel-go/observability"
)

// tracingCollector создаёт и завершает спаны для MongoDB команд.
// Корреляция Started → Succeeded/Failed выполняется по RequestID через sync.Map.
type tracingCollector struct {
	tracer observability.Tracer
	spans  sync.Map // map[int64]observability.Span
}

func newTracingCollector(tracer observability.Tracer) *tracingCollector {
	return &tracingCollector{tracer: tracer}
}

func (t *tracingCollector) started(ctx context.Context, evt *event.CommandStartedEvent, comment, collection string) {
	name := evt.CommandName
	if collection != "" {
		name = evt.CommandName + " " + collection
	}
	if comment != "" {
		name = comment
	}

	_, span := t.tracer.Start(ctx, "mongodb "+name, observability.WithSpanKind(observability.SpanKindClient))

	attrs := []observability.Field{
		observability.String("db.system", "mongodb"),
		observability.String("db.name", evt.DatabaseName),
		observability.String("db.operation", evt.CommandName),
	}
	if collection != "" {
		attrs = append(attrs, observability.String("db.mongodb.collection", collection))
	}
	span.SetAttributes(attrs...)

	t.spans.Store(evt.RequestID, span)
}

func (t *tracingCollector) succeeded(_ context.Context, evt *event.CommandSucceededEvent) {
	v, ok := t.spans.LoadAndDelete(evt.RequestID)
	if !ok {
		return
	}

	span := v.(observability.Span)
	span.SetStatus(observability.SpanStatusOK, "")
	span.End()
}

func (t *tracingCollector) failed(_ context.Context, evt *event.CommandFailedEvent) {
	v, ok := t.spans.LoadAndDelete(evt.RequestID)
	if !ok {
		return
	}

	span := v.(observability.Span)
	span.RecordError(errors.New(evt.Failure))
	span.SetStatus(observability.SpanStatusError, evt.Failure)
	span.End()
}
