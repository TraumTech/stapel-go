package observabilityfranzgo

import (
	"context"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/TraumTech/stapel-go/observability"
)

// Producer инструментирует отправку записей в Kafka: спан (SpanKindProducer),
// метрики и лог на каждую запись, плюс инжект trace-контекста в заголовки записи.
type Producer struct {
	tracer  *tracingCollector
	metrics *producerMetrics
	logging *loggingCollector
}

// NewProducer создаёт Producer из Observer.
func NewProducer(obs observability.Observer, opts ...Option) *Producer {
	o := resolveOptions(opts)
	return &Producer{
		tracer:  newTracingCollector(obs),
		metrics: newProducerMetrics(obs),
		logging: newLoggingCollector(obs, o.successLevel),
	}
}

// Produce оборачивает kgo.Client.Produce: открывает спан, инжектит trace-контекст
// в r.Headers и в promise записывает метрику, лог и завершает спан.
// Сигнатура и асинхронная семантика совпадают с kgo.Client.Produce.
func (p *Producer) Produce(ctx context.Context, cl *kgo.Client, r *kgo.Record, promise func(*kgo.Record, error)) {
	ctx, span := p.tracer.startProduce(ctx, r.Topic)
	observability.GetPropagator().Inject(ctx, newRecordCarrier(&r.Headers))
	start := time.Now()

	cl.Produce(ctx, r, func(rec *kgo.Record, err error) {
		dur := time.Since(start)
		if rec != nil {
			span.SetAttributes(
				observability.Int("messaging.kafka.partition", int(rec.Partition)),
				observability.Int64("messaging.kafka.offset", rec.Offset),
			)
		}
		p.tracer.end(span, err)
		p.metrics.record(ctx, r.Topic, dur, err)
		p.logging.logProduce(ctx, r.Topic, dur, err)

		if promise != nil {
			promise(rec, err)
		}
	})
}

// ProduceSync синхронно отправляет записи через Produce и возвращает первую
// возникшую ошибку. Каждая запись инструментируется независимо.
func (p *Producer) ProduceSync(ctx context.Context, cl *kgo.Client, records ...*kgo.Record) error {
	var (
		wg    sync.WaitGroup
		mu    sync.Mutex
		first error
	)

	wg.Add(len(records))
	for _, r := range records {
		p.Produce(ctx, cl, r, func(_ *kgo.Record, err error) {
			if err != nil {
				mu.Lock()
				if first == nil {
					first = err
				}
				mu.Unlock()
			}
			wg.Done()
		})
	}
	wg.Wait()

	return first
}
