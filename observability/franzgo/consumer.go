package observabilityfranzgo

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"runtime/debug"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/TraumTech/stapel-go/observability"
)

// Consumer инструментирует обработку записей из Kafka: спан (SpanKindConsumer),
// метрики и лог на каждую запись, плюс извлечение trace-контекста из заголовков.
//
// Consumer не управляет оффсетами — commit остаётся целиком на стороне
// приложения (cl.CommitRecords / cl.MarkCommitRecords / cl.CommitUncommittedOffsets).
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

// begin извлекает trace-контекст из записи и открывает спан.
func (c *Consumer) begin(ctx context.Context, r *kgo.Record) (context.Context, observability.Span, time.Time) {
	ctx = observability.GetPropagator().Extract(ctx, newRecordCarrier(&r.Headers))
	ctx, span := c.tracer.startConsume(ctx, r)
	return ctx, span, time.Now()
}

// finish завершает спан и записывает метрику и лог.
func (c *Consumer) finish(ctx context.Context, r *kgo.Record, span observability.Span, start time.Time, err error) {
	dur := time.Since(start)
	c.tracer.end(span, err)
	c.metrics.record(ctx, r.Topic, dur, err)
	c.logging.logConsume(ctx, r, dur, err)
	if isPanic(err) {
		c.metrics.recordPanic(ctx, r.Topic)
	}
}

// Iterate обходит все записи fetches, вызывая fn с контекстом, обогащённым
// trace-контекстом записи. Ошибка из fn попадает в статус спана, метрику и лог.
// Способ commit'а оффсетов выбирает приложение внутри/после fn.
func (c *Consumer) Iterate(ctx context.Context, fetches kgo.Fetches, fn func(context.Context, *kgo.Record) error) {
	it := fetches.RecordIter()
	for !it.Done() {
		r := it.Next()
		mctx, span, start := c.begin(ctx, r)
		err := safeCall(func() error { return fn(mctx, r) })
		c.finish(mctx, r, span, start, err)
	}
}

// beginBatch открывает спан батча записей одной топик-партиции (с links на
// producer-спаны записей).
func (c *Consumer) beginBatch(ctx context.Context, records []*kgo.Record) (context.Context, observability.Span, time.Time) {
	ctx, span := c.tracer.startConsumeBatch(ctx, records)
	return ctx, span, time.Now()
}

// finishBatch завершает спан батча и записывает метрику и лог.
func (c *Consumer) finishBatch(ctx context.Context, topic string, partition int32, size int, span observability.Span, start time.Time, err error) {
	dur := time.Since(start)
	c.tracer.end(span, err)
	c.metrics.recordBatch(ctx, topic, size, dur, err)
	c.logging.logConsumeBatch(ctx, topic, partition, size, dur, err)
	if isPanic(err) {
		c.metrics.recordPanic(ctx, topic)
	}
}

// IterateBatch обходит fetches по топик-партициям, вызывая fn один раз на каждую
// непустую топик-партицию со срезом её записей. Спан (SpanKindConsumer), метрика
// и лог открываются на весь батч; ошибка из fn попадает в их статус. Записи в
// срезе упорядочены по возрастанию оффсета — commit обычно делают пометкой
// последней записи (cl.MarkCommitRecords(recs[len(recs)-1])).
func (c *Consumer) IterateBatch(ctx context.Context, fetches kgo.Fetches, fn func(context.Context, []*kgo.Record) error) {
	fetches.EachPartition(func(p kgo.FetchTopicPartition) {
		if len(p.Records) == 0 {
			return
		}
		mctx, span, start := c.beginBatch(ctx, p.Records)
		err := safeCall(func() error { return fn(mctx, p.Records) })
		c.finishBatch(mctx, p.Topic, p.Partition, len(p.Records), span, start, err)
	})
}

// StartBatch открывает спан для батча записей одной топик-партиции и возвращает
// обогащённый контекст и функцию завершения. topic и partition берутся из первой
// записи — все записи должны принадлежать одной топик-партиции. Для пустого
// среза возвращает ctx без изменений и no-op finish.
//
//	for _, p := range partitionedRecords {
//		ctx, finish := consumer.StartBatch(ctx, p)
//		err := handleBatch(ctx, p)
//		finish(err)
//	}
func (c *Consumer) StartBatch(ctx context.Context, records []*kgo.Record) (context.Context, func(error)) {
	if len(records) == 0 {
		return ctx, func(error) {}
	}
	first := records[0]
	mctx, span, start := c.beginBatch(ctx, records)
	return mctx, func(err error) {
		c.finishBatch(mctx, first.Topic, first.Partition, len(records), span, start, err)
	}
}

// Batches возвращает range-over-func итератор по батчам записей, сгруппированным
// по топик-партиции. Спан/метрика/лог открываются на весь батч; ошибку
// обработчика прокидывают через MarkError(ctx, err). break/return в теле
// корректно завершают текущий батч и прекращают обход.
//
//	for ctx, recs := range consumer.Batches(ctx, fetches) {
//		if err := handleBatch(ctx, recs); err != nil {
//			observabilityfranzgo.MarkError(ctx, err)
//			continue
//		}
//		cl.MarkCommitRecords(recs[len(recs)-1])
//	}
func (c *Consumer) Batches(ctx context.Context, fetches kgo.Fetches) iter.Seq2[context.Context, []*kgo.Record] {
	return func(yield func(context.Context, []*kgo.Record) bool) {
		cont := true
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			if !cont || len(p.Records) == 0 {
				return
			}
			mctx, span, start := c.beginBatch(ctx, p.Records)
			slot := &errSlot{}
			mctx = context.WithValue(mctx, errSlotKey{}, slot)

			cont = yield(mctx, p.Records)

			c.finishBatch(mctx, p.Topic, p.Partition, len(p.Records), span, start, slot.err)
		})
	}
}

// Start открывает спан для одной записи и возвращает обогащённый контекст и
// функцию завершения. finish(err) завершает спан, пишет метрику и лог.
// Вариант для ручного управления циклом и commit'ом:
//
//	it := fetches.RecordIter()
//	for !it.Done() {
//		r := it.Next()
//		ctx, finish := consumer.Start(ctx, r)
//		err := handle(ctx, r)
//		finish(err)
//	}
func (c *Consumer) Start(ctx context.Context, r *kgo.Record) (context.Context, func(error)) {
	mctx, span, start := c.begin(ctx, r)
	return mctx, func(err error) {
		c.finish(mctx, r, span, start, err)
	}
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

// MarkError помечает спан текущей записи Records-итератора ошибкой.
// Используется внутри range-цикла, т.к. тело range не может вернуть ошибку
// итератору напрямую. Вне Records-итератора вызов игнорируется.
func MarkError(ctx context.Context, err error) {
	if s, ok := ctx.Value(errSlotKey{}).(*errSlot); ok {
		s.err = err
	}
}

// Records возвращает range-over-func итератор по записям fetches. Спан открывается
// перед телом цикла и завершается после него; ошибку обработчика прокидывают в
// спан через MarkError(ctx, err). break/return в теле корректно завершают
// текущий спан и прекращают обход.
//
//	for ctx, r := range consumer.Records(ctx, fetches) {
//		if err := handle(ctx, r); err != nil {
//			observabilityfranzgo.MarkError(ctx, err)
//			continue
//		}
//		cl.MarkCommitRecords(r)
//	}
func (c *Consumer) Records(ctx context.Context, fetches kgo.Fetches) iter.Seq2[context.Context, *kgo.Record] {
	return func(yield func(context.Context, *kgo.Record) bool) {
		it := fetches.RecordIter()
		for !it.Done() {
			r := it.Next()
			mctx, span, start := c.begin(ctx, r)
			slot := &errSlot{}
			mctx = context.WithValue(mctx, errSlotKey{}, slot)

			cont := yield(mctx, r)

			c.finish(mctx, r, span, start, slot.err)
			if !cont {
				return
			}
		}
	}
}
