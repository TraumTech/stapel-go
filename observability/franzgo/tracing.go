package observabilityfranzgo

import (
	"context"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/TraumTech/stapel-go/observability"
)

const messagingSystem = "kafka"

// tracingCollector создаёт и завершает спаны для produce/consume операций.
type tracingCollector struct {
	tracer observability.Tracer
}

func newTracingCollector(tracer observability.Tracer) *tracingCollector {
	return &tracingCollector{tracer: tracer}
}

// startProduce открывает спан отправки записи (SpanKindProducer).
func (t *tracingCollector) startProduce(ctx context.Context, topic string) (context.Context, observability.Span) {
	ctx, span := t.tracer.Start(ctx, "kafka publish "+topic, observability.WithSpanKind(observability.SpanKindProducer))
	span.SetAttributes(
		observability.String("messaging.system", messagingSystem),
		observability.String("messaging.operation", "publish"),
		observability.String("messaging.destination", topic),
	)
	return ctx, span
}

// startConsume открывает спан обработки записи (SpanKindConsumer).
func (t *tracingCollector) startConsume(ctx context.Context, r *kgo.Record) (context.Context, observability.Span) {
	ctx, span := t.tracer.Start(ctx, "kafka receive "+r.Topic, observability.WithSpanKind(observability.SpanKindConsumer))
	span.SetAttributes(
		observability.String("messaging.system", messagingSystem),
		observability.String("messaging.operation", "receive"),
		observability.String("messaging.source", r.Topic),
		observability.Int("messaging.kafka.partition", int(r.Partition)),
		observability.Int64("messaging.kafka.offset", r.Offset),
	)
	return ctx, span
}

// startConsumeBatch открывает спан обработки батча записей одной топик-партиции
// (SpanKindConsumer). topic/partition берутся из первой записи. Спан создаётся
// как дочерний к переданному ctx, но дополнительно линкуется на producer-спан
// каждой записи (trace-контекст извлекается из заголовков): записи батча могут
// принадлежать разным трейсам, поэтому связь выражается через links, а не
// parent-child.
func (t *tracingCollector) startConsumeBatch(ctx context.Context, records []*kgo.Record) (context.Context, observability.Span) {
	first := records[0]
	opts := make([]observability.SpanOption, 0, len(records)+1)
	opts = append(opts, observability.WithSpanKind(observability.SpanKindConsumer))
	for _, r := range records {
		lctx := observability.GetPropagator().Extract(ctx, newRecordCarrier(&r.Headers))
		opts = append(opts, observability.WithLinkFromContext(lctx))
	}

	ctx, span := t.tracer.Start(ctx, "kafka receive batch "+first.Topic, opts...)
	span.SetAttributes(
		observability.String("messaging.system", messagingSystem),
		observability.String("messaging.operation", "receive"),
		observability.String("messaging.source", first.Topic),
		observability.Int("messaging.kafka.partition", int(first.Partition)),
		observability.Int("messaging.batch.size", len(records)),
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
