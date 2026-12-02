package observabilitykafkago

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"runtime/debug"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/TraumTech/stapel-go/observability"
)

// reader — часть kafka.Reader, нужная Consumer'у для цикловых хелперов. Выделена
// в интерфейс ради тестируемости; в проде реализуется *kafka.Reader.
type reader interface {
	FetchMessage(ctx context.Context) (kafka.Message, error)
}

// Consumer инструментирует обработку сообщений из Kafka: спан (SpanKindConsumer),
// метрики и лог на каждое сообщение, плюс извлечение trace-контекста из
// заголовков.
//
// Consumer не управляет оффсетами — commit остаётся целиком на стороне
// приложения (Reader.CommitMessages). У kafka-go нет батчей по топик-партициям,
// как у franz-go: Reader — потоковый. Батч-методы (StartBatch / ConsumeBatch)
// работают со срезом сообщений, который приложение накапливает само.
type Consumer struct {
	tracer  *tracingCollector
	metrics *consumerMetrics
	logging *loggingCollector
}

// NewConsumer создаёт Consumer из Observer.
func NewConsumer(obs observability.Observer, opts ...Option) *Consumer {
	o := resolveOptions(opts)
	return &Consumer{
		tracer:  newTracingCollector(obs),
		metrics: newConsumerMetrics(obs),
		logging: newLoggingCollector(obs, o.successLevel),
	}
}

// begin извлекает trace-контекст из сообщения и открывает спан.
func (c *Consumer) begin(ctx context.Context, msg *kafka.Message) (context.Context, observability.Span, time.Time) {
	ctx = observability.GetPropagator().Extract(ctx, newMessageCarrier(&msg.Headers))
	ctx, span := c.tracer.startConsume(ctx, msg)
	return ctx, span, time.Now()
}

// finish завершает спан и записывает метрику и лог.
func (c *Consumer) finish(ctx context.Context, msg *kafka.Message, span observability.Span, start time.Time, err error) {
	dur := time.Since(start)
	c.tracer.end(span, err)
	c.metrics.record(ctx, msg.Topic, dur, err)
	c.logging.logConsume(ctx, msg, dur, err)
	if isPanic(err) {
		c.metrics.recordPanic(ctx, msg.Topic)
	}
}

// Start открывает спан для одного уже прочитанного сообщения и возвращает
// обогащённый контекст и функцию завершения. finish(err) завершает спан, пишет
// метрику и лог. Вариант для ручного управления циклом и commit'ом:
//
//	for {
//		msg, err := r.FetchMessage(ctx)
//		if err != nil {
//			break
//		}
//		ctx, finish := consumer.Start(ctx, &msg)
//		err = handle(ctx, &msg)
//		finish(err)
//		if err == nil {
//			_ = r.CommitMessages(ctx, msg)
//		}
//	}
func (c *Consumer) Start(ctx context.Context, msg *kafka.Message) (context.Context, func(error)) {
	mctx, span, start := c.begin(ctx, msg)
	return mctx, func(err error) {
		c.finish(mctx, msg, span, start, err)
	}
}

// Consume читает сообщения из r в цикле (Reader.FetchMessage), инструментирует
// каждое и вызывает fn с контекстом, обогащённым trace-контекстом сообщения.
// Ошибка из fn попадает в статус спана, метрику и лог. Цикл завершается, когда
// FetchMessage возвращает ошибку (отмена ctx, закрытие reader'а) — она и
// возвращается из Consume. Способ commit'а выбирает приложение внутри fn
// (Reader.CommitMessages).
//
// Паника обработчика перехватывается (recovery), оборачивается в panicError и
// трактуется как ошибка обработки сообщения — обход продолжается со следующего.
func (c *Consumer) Consume(ctx context.Context, r reader, fn func(context.Context, *kafka.Message) error) error {
	for {
		msg, err := r.FetchMessage(ctx)
		if err != nil {
			return err
		}
		mctx, span, start := c.begin(ctx, &msg)
		ferr := safeCall(func() error { return fn(mctx, &msg) })
		c.finish(mctx, &msg, span, start, ferr)
	}
}

// Messages возвращает range-over-func итератор по сообщениям r. Спан открывается
// перед телом цикла и завершается после него; ошибку обработчика прокидывают в
// спан через MarkError(ctx, err). break/return в теле корректно завершают
// текущий спан и прекращают обход.
//
//	for ctx, msg := range consumer.Messages(ctx, r) {
//		if err := handle(ctx, msg); err != nil {
//			observabilitykafkago.MarkError(ctx, err)
//			continue
//		}
//		_ = r.CommitMessages(ctx, *msg)
//	}
//
// Обход прекращается, когда FetchMessage возвращает ошибку (отмена ctx, закрытие
// reader'а). В отличие от Consume, эта терминальная ошибка не возвращается —
// для её обработки используйте Consume.
func (c *Consumer) Messages(ctx context.Context, r reader) iter.Seq2[context.Context, *kafka.Message] {
	return func(yield func(context.Context, *kafka.Message) bool) {
		for {
			msg, err := r.FetchMessage(ctx)
			if err != nil {
				return
			}
			mctx, span, start := c.begin(ctx, &msg)
			slot := &errSlot{}
			mctx = context.WithValue(mctx, errSlotKey{}, slot)

			cont := yield(mctx, &msg)

			c.finish(mctx, &msg, span, start, slot.err)
			if !cont {
				return
			}
		}
	}
}

// beginBatch открывает спан батча сообщений (с links на producer-спаны).
func (c *Consumer) beginBatch(ctx context.Context, msgs []kafka.Message) (context.Context, observability.Span, time.Time) {
	ctx, span := c.tracer.startConsumeBatch(ctx, msgs)
	return ctx, span, time.Now()
}

// finishBatch завершает спан батча и записывает метрику и лог.
func (c *Consumer) finishBatch(ctx context.Context, topic string, partition, size int, span observability.Span, start time.Time, err error) {
	dur := time.Since(start)
	c.tracer.end(span, err)
	c.metrics.recordBatch(ctx, topic, size, dur, err)
	c.logging.logConsumeBatch(ctx, topic, partition, size, dur, err)
	if isPanic(err) {
		c.metrics.recordPanic(ctx, topic)
	}
}

// StartBatch открывает спан для батча сообщений и возвращает обогащённый контекст
// и функцию завершения. topic и partition берутся из первого сообщения. Для
// пустого среза возвращает ctx без изменений и no-op finish.
//
//	ctx, finish := consumer.StartBatch(ctx, msgs)
//	err := handleBatch(ctx, msgs)
//	finish(err)
func (c *Consumer) StartBatch(ctx context.Context, msgs []kafka.Message) (context.Context, func(error)) {
	if len(msgs) == 0 {
		return ctx, func(error) {}
	}
	first := &msgs[0]
	mctx, span, start := c.beginBatch(ctx, msgs)
	return mctx, func(err error) {
		c.finishBatch(mctx, first.Topic, first.Partition, len(msgs), span, start, err)
	}
}

// ConsumeBatch инструментирует обработку батча сообщений: открывает спан, метрику
// и лог на весь батч и вызывает fn со срезом. topic и partition берутся из
// первого сообщения; ошибка из fn попадает в их статус. Для пустого среза fn не
// вызывается. Паника обработчика перехватывается (recovery) и трактуется как
// ошибка обработки батча.
func (c *Consumer) ConsumeBatch(ctx context.Context, msgs []kafka.Message, fn func(context.Context, []kafka.Message) error) error {
	if len(msgs) == 0 {
		return nil
	}
	first := &msgs[0]
	mctx, span, start := c.beginBatch(ctx, msgs)
	err := safeCall(func() error { return fn(mctx, msgs) })
	c.finishBatch(mctx, first.Topic, first.Partition, len(msgs), span, start, err)
	return err
}

func safeCall(call func() error) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = &panicError{value: p, stack: debug.Stack()}
		}
	}()
	return call()
}

type panicError struct {
	value any
	stack []byte
}

func (e *panicError) Error() string {
	return fmt.Sprintf("panic recovered: %v", e.value)
}

// Stack возвращает стек-трейс, снятый в момент паники.
func (e *panicError) Stack() []byte {
	return e.stack
}

// Unwrap раскрывает исходную ошибку, если паника произошла со значением error
// (поддержка errors.Is/errors.As).
func (e *panicError) Unwrap() error {
	if err, ok := e.value.(error); ok {
		return err
	}
	return nil
}

// isPanic сообщает, является ли ошибка перехваченной паникой (см. safeCall).
func isPanic(err error) bool {
	var pe *panicError
	return errors.As(err, &pe)
}

type errSlotKey struct{}

type errSlot struct {
	err error
}

// MarkError помечает спан текущего сообщения Messages-итератора ошибкой.
// Используется внутри range-цикла, т.к. тело range не может вернуть ошибку
// итератору напрямую. Вне Messages-итератора вызов игнорируется.
func MarkError(ctx context.Context, err error) {
	if s, ok := ctx.Value(errSlotKey{}).(*errSlot); ok {
		s.err = err
	}
}
