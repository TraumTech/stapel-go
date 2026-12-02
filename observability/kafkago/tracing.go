package observabilitykafkago

import (
	"context"

	"github.com/segmentio/kafka-go"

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

// startProduce открывает спан отправки сообщения (SpanKindProducer).
func (t *tracingCollector) startProduce(ctx context.Context, topic string) (context.Context, observability.Span) {
	ctx, span := t.tracer.Start(ctx, "kafka publish "+topic, observability.WithSpanKind(observability.SpanKindProducer))
	span.SetAttributes(
		observability.String("messaging.system", messagingSystem),
		observability.String("messaging.operation", "publish"),
		observability.String("messaging.destination", topic),
	)
	return ctx, span
}

// startConsume открывает спан обработки сообщения (SpanKindConsumer).
func (t *tracingCollector) startConsume(ctx context.Context, msg *kafka.Message) (context.Context, observability.Span) {
	ctx, span := t.tracer.Start(ctx, "kafka receive "+msg.Topic, observability.WithSpanKind(observability.SpanKindConsumer))
	span.SetAttributes(
		observability.String("messaging.system", messagingSystem),
		observability.String("messaging.operation", "receive"),
		observability.String("messaging.source", msg.Topic),
		observability.Int("messaging.kafka.partition", msg.Partition),
		observability.Int64("messaging.kafka.offset", msg.Offset),
	)
	return ctx, span
}

// startConsumeBatch открывает спан обработки батча сообщений (SpanKindConsumer).
// topic/partition берутся из первого сообщения. Спан создаётся как дочерний к
// переданному ctx, но дополнительно линкуется на producer-спан каждого сообщения
// (trace-контекст извлекается из заголовков): сообщения батча могут принадлежать
// разным трейсам, поэтому связь выражается через links, а не parent-child.
func (t *tracingCollector) startConsumeBatch(ctx context.Context, msgs []kafka.Message) (context.Context, observability.Span) {
	first := msgs[0]
	opts := make([]observability.SpanOption, 0, len(msgs)+1)
	opts = append(opts, observability.WithSpanKind(observability.SpanKindConsumer))
	for i := range msgs {
		lctx := observability.GetPropagator().Extract(ctx, newMessageCarrier(&msgs[i].Headers))
		opts = append(opts, observability.WithLinkFromContext(lctx))
	}

	ctx, span := t.tracer.Start(ctx, "kafka receive batch "+first.Topic, opts...)
	span.SetAttributes(
		observability.String("messaging.system", messagingSystem),
		observability.String("messaging.operation", "receive"),
		observability.String("messaging.source", first.Topic),
		observability.Int("messaging.kafka.partition", first.Partition),
		observability.Int("messaging.batch.size", len(msgs)),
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
