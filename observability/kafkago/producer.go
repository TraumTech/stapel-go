package observabilitykafkago

import (
	"context"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/TraumTech/stapel-go/observability"
)

// writer — часть kafka.Writer, нужная Producer'у. Выделена в интерфейс ради
// тестируемости; в проде реализуется *kafka.Writer.
type writer interface {
	WriteMessages(ctx context.Context, msgs ...kafka.Message) error
}

// Producer инструментирует отправку сообщений в Kafka: спан (SpanKindProducer),
// метрики и лог на каждое сообщение, плюс инжект trace-контекста в заголовки
// сообщения. Оборачивает kafka.Writer.WriteMessages.
type Producer struct {
	tracer  *tracingCollector
	metrics *producerMetrics
	logging *loggingCollector

	// topic — топик по умолчанию для сообщений без собственного Topic. Совпадает
	// с kafka.Writer.Topic: его задают на writer'е, когда все сообщения идут в
	// один топик. Если на writer'е топик не задан, его указывают в каждом
	// сообщении (msg.Topic).
	topic string
}

// NewProducer создаёт Producer из Observer. defaultTopic — топик writer'а
// (kafka.Writer.Topic) для сообщений без собственного Topic; если writer
// настроен на пер-сообщенческие топики, передайте "".
func NewProducer(obs observability.Observer, defaultTopic string, opts ...Option) *Producer {
	o := resolveOptions(opts)
	return &Producer{
		tracer:  newTracingCollector(obs),
		metrics: newProducerMetrics(obs),
		logging: newLoggingCollector(obs, o.successLevel),
		topic:   defaultTopic,
	}
}

// WriteMessages инструментирует kafka.Writer.WriteMessages: на каждое сообщение
// открывает спан, инжектит trace-контекст в его заголовки, затем одним вызовом
// отправляет все сообщения и записывает метрику, лог и завершает спан с ошибкой
// этого сообщения. Длительность общая для всех сообщений вызова — это время
// одного WriteMessages. Возвращается исходная ошибка kafka.Writer.WriteMessages
// (nil, kafka.WriteErrors или ошибка контекста).
//
// При синхронной отправке (Writer.Async == false) kafka.WriteErrors содержит
// ошибку по каждому сообщению; в асинхронном режиме WriteMessages возвращает nil
// сразу, поэтому все спаны завершаются как успешные.
func (p *Producer) WriteMessages(ctx context.Context, w writer, msgs ...kafka.Message) error {
	if len(msgs) == 0 {
		return w.WriteMessages(ctx)
	}

	spans := make([]observability.Span, len(msgs))
	topics := make([]string, len(msgs))
	for i := range msgs {
		topics[i] = p.topicOf(&msgs[i])
		mctx, span := p.tracer.startProduce(ctx, topics[i])
		observability.GetPropagator().Inject(mctx, newMessageCarrier(&msgs[i].Headers))
		spans[i] = span
	}

	start := time.Now()
	err := w.WriteMessages(ctx, msgs...)
	dur := time.Since(start)

	for i := range msgs {
		merr := writeErrorFor(err, i, len(msgs))
		p.tracer.end(spans[i], merr)
		p.metrics.record(ctx, topics[i], dur, merr)
		p.logging.logProduce(ctx, topics[i], dur, merr)
	}

	return err
}

// topicOf выбирает топик сообщения: собственный msg.Topic имеет приоритет, иначе
// берётся топик writer'а (p.topic).
func (p *Producer) topicOf(msg *kafka.Message) string {
	if msg.Topic != "" {
		return msg.Topic
	}
	return p.topic
}

// writeErrorFor извлекает ошибку i-го сообщения из результата WriteMessages.
// kafka.WriteErrors — это срез ошибок по индексам сообщений (nil, если сообщение
// записано). Иные ошибки (ошибка контекста, валидации) относятся ко всем
// сообщениям вызова.
func writeErrorFor(err error, i, n int) error {
	if err == nil {
		return nil
	}
	if werr, ok := err.(kafka.WriteErrors); ok && len(werr) == n {
		return werr[i]
	}
	return err
}
