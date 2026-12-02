package observabilityfranzgo

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/TraumTech/stapel-go/observability"
	"github.com/TraumTech/stapel-go/observability/apitest"
)

func newTestConsumer() (*Consumer, *apitest.Logger, *apitest.Metrics, *apitest.Tracer) {
	logger := &apitest.Logger{}
	metrics := apitest.NewMetrics()
	tracer := &apitest.Tracer{}
	obs := observability.New("test", "test", logger, metrics, tracer)
	return NewConsumer(obs), logger, metrics, tracer
}

func fetchesWith(records ...*kgo.Record) kgo.Fetches {
	parts := make([]kgo.FetchPartition, len(records))
	for i, r := range records {
		parts[i] = kgo.FetchPartition{Partition: r.Partition, Records: []*kgo.Record{r}}
	}
	return kgo.Fetches{
		{Topics: []kgo.FetchTopic{{Topic: "orders", Partitions: parts}}},
	}
}

func rec(partition int32, offset int64) *kgo.Record {
	return &kgo.Record{Topic: "orders", Partition: partition, Offset: offset, Value: []byte("v")}
}

// fetchesParts строит Fetches с заданными топик-партициями (топик "orders"),
// сохраняя несколько записей в одной партиции для батчевых тестов.
func fetchesParts(parts ...kgo.FetchPartition) kgo.Fetches {
	return kgo.Fetches{
		{Topics: []kgo.FetchTopic{{Topic: "orders", Partitions: parts}}},
	}
}

func part(partition int32, records ...*kgo.Record) kgo.FetchPartition {
	return kgo.FetchPartition{Partition: partition, Records: records}
}

func TestConsumerIterateSuccess(t *testing.T) {
	c, _, metrics, tracer := newTestConsumer()
	fetches := fetchesWith(rec(0, 1), rec(0, 2))

	var seen int
	c.Iterate(context.Background(), fetches, func(_ context.Context, _ *kgo.Record) error {
		seen++
		return nil
	})

	assert.Equal(t, 2, seen)
	require.Len(t, tracer.Spans, 2)
	assert.Equal(t, observability.SpanKindConsumer, tracer.Spans[0].Kind)
	assert.Equal(t, observability.SpanStatusOK, tracer.Spans[0].Status)
	assert.True(t, tracer.Spans[0].Ended)

	calls := metrics.Counters["kafka_consume_records_total"].Calls
	require.Len(t, calls, 2)
	assert.Contains(t, calls[0].Attrs, observability.KeyValue{Key: "status", Value: "ok"})
}

func TestConsumerIterateError(t *testing.T) {
	c, logger, metrics, tracer := newTestConsumer()
	fetches := fetchesWith(rec(0, 1))
	wantErr := errors.New("handler boom")

	c.Iterate(context.Background(), fetches, func(_ context.Context, _ *kgo.Record) error {
		return wantErr
	})

	require.Len(t, tracer.Spans, 1)
	assert.Equal(t, observability.SpanStatusError, tracer.Spans[0].Status)
	assert.Equal(t, []error{wantErr}, tracer.Spans[0].Errors)

	calls := metrics.Counters["kafka_consume_records_total"].Calls
	require.Len(t, calls, 1)
	assert.Contains(t, calls[0].Attrs, observability.KeyValue{Key: "status", Value: "error"})

	require.NotEmpty(t, logger.Entries)
	assert.Equal(t, "error", logger.Entries[0].Level)
}

func TestConsumerIteratePanicRecovered(t *testing.T) {
	c, logger, metrics, tracer := newTestConsumer()
	fetches := fetchesWith(rec(0, 1), rec(0, 2))

	var seen int
	require.NotPanics(t, func() {
		c.Iterate(context.Background(), fetches, func(_ context.Context, r *kgo.Record) error {
			seen++
			if r.Offset == 1 {
				panic("handler boom")
			}
			return nil
		})
	})

	// Паника первой записи не прервала обход — вторая обработана.
	assert.Equal(t, 2, seen)
	require.Len(t, tracer.Spans, 2)
	assert.Equal(t, observability.SpanStatusError, tracer.Spans[0].Status)
	assert.Equal(t, observability.SpanStatusOK, tracer.Spans[1].Status)

	require.Len(t, tracer.Spans[0].Errors, 1)
	var perr *panicError
	require.ErrorAs(t, tracer.Spans[0].Errors[0], &perr)
	assert.Equal(t, "handler boom", perr.value)
	assert.NotEmpty(t, perr.Stack())

	calls := metrics.Counters["kafka_consume_records_total"].Calls
	require.Len(t, calls, 2)
	assert.Contains(t, calls[0].Attrs, observability.KeyValue{Key: "status", Value: "error"})

	// Отдельный счётчик паник: одна паника, controller=kafka, method=topic.
	panicCalls := metrics.Counters["controller_panics_recovered_total"].Calls
	require.Len(t, panicCalls, 1)
	assert.Contains(t, panicCalls[0].Attrs, observability.KeyValue{Key: "controller", Value: "kafka"})
	assert.Contains(t, panicCalls[0].Attrs, observability.KeyValue{Key: "method", Value: "orders"})

	require.NotEmpty(t, logger.Entries)
	assert.Equal(t, "error", logger.Entries[0].Level)
}

func TestConsumerIterateUnary_NoPanic_NoPanicMetric(t *testing.T) {
	c, _, metrics, _ := newTestConsumer()
	fetches := fetchesWith(rec(0, 1))

	c.Iterate(context.Background(), fetches, func(_ context.Context, _ *kgo.Record) error {
		return errors.New("ordinary error")
	})

	// Обычная ошибка обработчика не считается паникой.
	assert.Empty(t, metrics.Counters["controller_panics_recovered_total"].Calls)
}

func TestConsumerIteratePanicUnwrapsError(t *testing.T) {
	c, _, _, tracer := newTestConsumer()
	fetches := fetchesWith(rec(0, 1))
	wantErr := errors.New("typed boom")

	require.NotPanics(t, func() {
		c.Iterate(context.Background(), fetches, func(_ context.Context, _ *kgo.Record) error {
			panic(wantErr)
		})
	})

	require.Len(t, tracer.Spans, 1)
	require.Len(t, tracer.Spans[0].Errors, 1)
	assert.ErrorIs(t, tracer.Spans[0].Errors[0], wantErr)
}

func TestConsumerIterateBatchPanicRecovered(t *testing.T) {
	c, logger, metrics, tracer := newTestConsumer()
	fetches := fetchesParts(
		part(0, rec(0, 1), rec(0, 2)),
		part(1, rec(1, 5)),
	)

	var batches int
	require.NotPanics(t, func() {
		c.IterateBatch(context.Background(), fetches, func(_ context.Context, recs []*kgo.Record) error {
			batches++
			if recs[0].Partition == 0 {
				panic("batch boom")
			}
			return nil
		})
	})

	// Паника первого батча не прервала обход остальных топик-партиций.
	assert.Equal(t, 2, batches)
	require.Len(t, tracer.Spans, 2)
	assert.Equal(t, observability.SpanStatusError, tracer.Spans[0].Status)
	assert.Equal(t, observability.SpanStatusOK, tracer.Spans[1].Status)

	recCalls := metrics.Counters["kafka_consume_batches_total"].Calls
	require.Len(t, recCalls, 2)
	assert.Contains(t, recCalls[0].Attrs, observability.KeyValue{Key: "status", Value: "error"})

	// Счётчик паник: только паникнувший батч (партиция 0).
	panicCalls := metrics.Counters["controller_panics_recovered_total"].Calls
	require.Len(t, panicCalls, 1)
	assert.Contains(t, panicCalls[0].Attrs, observability.KeyValue{Key: "controller", Value: "kafka"})

	require.NotEmpty(t, logger.Entries)
	assert.Equal(t, "error", logger.Entries[0].Level)
}

func TestConsumerStart(t *testing.T) {
	c, _, metrics, tracer := newTestConsumer()
	r := rec(3, 42)

	ctx, finish := c.Start(context.Background(), r)
	assert.NotNil(t, ctx)
	finish(nil)

	require.Len(t, tracer.Spans, 1)
	span := tracer.Spans[0]
	assert.True(t, span.Ended)
	assert.Equal(t, 3, span.Attributes["messaging.kafka.partition"])
	assert.Equal(t, int64(42), span.Attributes["messaging.kafka.offset"])
	assert.Len(t, metrics.Histograms["kafka_consume_duration_seconds"].Calls, 1)
}

func TestConsumerRecordsSeqWithMarkError(t *testing.T) {
	c, _, _, tracer := newTestConsumer()
	fetches := fetchesWith(rec(0, 1), rec(0, 2))
	wantErr := errors.New("seq boom")

	var seen int
	for ctx, r := range c.Records(context.Background(), fetches) {
		seen++
		if r.Offset == 1 {
			MarkError(ctx, wantErr)
		}
	}

	assert.Equal(t, 2, seen)
	require.Len(t, tracer.Spans, 2)
	assert.Equal(t, observability.SpanStatusError, tracer.Spans[0].Status)
	assert.Equal(t, observability.SpanStatusOK, tracer.Spans[1].Status)
}

func TestConsumerRecordsSeqBreak(t *testing.T) {
	c, _, _, tracer := newTestConsumer()
	fetches := fetchesWith(rec(0, 1), rec(0, 2), rec(0, 3))

	var seen int
	for range c.Records(context.Background(), fetches) {
		seen++
		break
	}

	assert.Equal(t, 1, seen)
	// Спан первой записи завершён несмотря на break, остальные не открыты.
	require.Len(t, tracer.Spans, 1)
	assert.True(t, tracer.Spans[0].Ended)
}

func TestConsumerIterateBatchSuccess(t *testing.T) {
	c, _, metrics, tracer := newTestConsumer()
	fetches := fetchesParts(part(0, rec(0, 1), rec(0, 2), rec(0, 3)))

	var calls int
	var sizes []int
	c.IterateBatch(context.Background(), fetches, func(_ context.Context, recs []*kgo.Record) error {
		calls++
		sizes = append(sizes, len(recs))
		return nil
	})

	assert.Equal(t, 1, calls)
	assert.Equal(t, []int{3}, sizes)

	require.Len(t, tracer.Spans, 1)
	span := tracer.Spans[0]
	assert.Equal(t, "kafka receive batch orders", span.Name)
	assert.Equal(t, observability.SpanKindConsumer, span.Kind)
	assert.Equal(t, observability.SpanStatusOK, span.Status)
	assert.True(t, span.Ended)
	assert.Equal(t, 3, span.Attributes["messaging.batch.size"])
	assert.Equal(t, 0, span.Attributes["messaging.kafka.partition"])

	// Записи батча учтены в общем счётчике записей (+size), наравне с одиночными.
	recCalls := metrics.Counters["kafka_consume_records_total"].Calls
	require.Len(t, recCalls, 1)
	assert.Equal(t, float64(3), recCalls[0].Value)
	assert.Contains(t, recCalls[0].Attrs, observability.KeyValue{Key: "status", Value: "ok"})

	// Сам батч учтён отдельным счётчиком батчей (+1).
	batchCalls := metrics.Counters["kafka_consume_batches_total"].Calls
	require.Len(t, batchCalls, 1)
	assert.Equal(t, float64(1), batchCalls[0].Value)
	assert.Contains(t, batchCalls[0].Attrs, observability.KeyValue{Key: "status", Value: "ok"})
	assert.Len(t, metrics.Histograms["kafka_consume_batch_duration_seconds"].Calls, 1)
}

func TestConsumerIterateBatchMultiPartition(t *testing.T) {
	c, _, metrics, tracer := newTestConsumer()
	fetches := fetchesParts(
		part(0, rec(0, 1), rec(0, 2)),
		part(1, rec(1, 5)),
	)

	var sizes []int
	c.IterateBatch(context.Background(), fetches, func(_ context.Context, recs []*kgo.Record) error {
		sizes = append(sizes, len(recs))
		return nil
	})

	assert.ElementsMatch(t, []int{2, 1}, sizes)
	require.Len(t, tracer.Spans, 2)

	// По одному вызову счётчика батчей на каждую топик-партицию.
	batchCalls := metrics.Counters["kafka_consume_batches_total"].Calls
	require.Len(t, batchCalls, 2)

	// Записи всех батчей попали в общий счётчик записей: 2 + 1.
	recCalls := metrics.Counters["kafka_consume_records_total"].Calls
	require.Len(t, recCalls, 2)
	var total float64
	for _, c := range recCalls {
		total += c.Value
	}
	assert.Equal(t, float64(3), total)
}

func TestConsumerIterateBatchSkipsEmptyPartition(t *testing.T) {
	c, _, _, tracer := newTestConsumer()
	fetches := fetchesParts(part(0), part(1, rec(1, 1)))

	var calls int
	c.IterateBatch(context.Background(), fetches, func(_ context.Context, _ []*kgo.Record) error {
		calls++
		return nil
	})

	assert.Equal(t, 1, calls)
	require.Len(t, tracer.Spans, 1)
}

func TestConsumerIterateBatchError(t *testing.T) {
	c, logger, metrics, tracer := newTestConsumer()
	fetches := fetchesParts(part(0, rec(0, 1), rec(0, 2)))
	wantErr := errors.New("batch boom")

	c.IterateBatch(context.Background(), fetches, func(_ context.Context, _ []*kgo.Record) error {
		return wantErr
	})

	require.Len(t, tracer.Spans, 1)
	assert.Equal(t, observability.SpanStatusError, tracer.Spans[0].Status)
	assert.Equal(t, []error{wantErr}, tracer.Spans[0].Errors)

	// Ошибочный батч: записи и сам батч учтены со status=error.
	recCalls := metrics.Counters["kafka_consume_records_total"].Calls
	require.Len(t, recCalls, 1)
	assert.Equal(t, float64(2), recCalls[0].Value)
	assert.Contains(t, recCalls[0].Attrs, observability.KeyValue{Key: "status", Value: "error"})

	batchCalls := metrics.Counters["kafka_consume_batches_total"].Calls
	require.Len(t, batchCalls, 1)
	assert.Contains(t, batchCalls[0].Attrs, observability.KeyValue{Key: "status", Value: "error"})

	require.NotEmpty(t, logger.Entries)
	assert.Equal(t, "error", logger.Entries[0].Level)
	assert.Equal(t, "kafka consume batch failed", logger.Entries[0].Msg)
}

func TestConsumerStartBatch(t *testing.T) {
	c, _, metrics, tracer := newTestConsumer()
	records := []*kgo.Record{rec(3, 41), rec(3, 42)}

	ctx, finish := c.StartBatch(context.Background(), records)
	assert.NotNil(t, ctx)
	finish(nil)

	require.Len(t, tracer.Spans, 1)
	span := tracer.Spans[0]
	assert.True(t, span.Ended)
	assert.Equal(t, 3, span.Attributes["messaging.kafka.partition"])
	assert.Equal(t, 2, span.Attributes["messaging.batch.size"])
	require.Len(t, metrics.Counters["kafka_consume_records_total"].Calls, 1)
	assert.Equal(t, float64(2), metrics.Counters["kafka_consume_records_total"].Calls[0].Value)
	require.Len(t, metrics.Counters["kafka_consume_batches_total"].Calls, 1)
	assert.Equal(t, float64(1), metrics.Counters["kafka_consume_batches_total"].Calls[0].Value)
}

func TestConsumerBatchSpanLinks(t *testing.T) {
	c, _, _, tracer := newTestConsumer()
	records := []*kgo.Record{rec(0, 1), rec(0, 2), rec(0, 3)}

	_, finish := c.StartBatch(context.Background(), records)
	finish(nil)

	require.Len(t, tracer.Spans, 1)
	// Батч-спан линкуется на producer-спан каждой записи пачки.
	assert.Equal(t, 3, tracer.Spans[0].Links)
}

func TestConsumerStartBatchEmpty(t *testing.T) {
	c, _, _, tracer := newTestConsumer()

	ctx := context.Background()
	gotCtx, finish := c.StartBatch(ctx, nil)
	assert.Equal(t, ctx, gotCtx)
	finish(nil) // no-op, не должен паниковать

	assert.Empty(t, tracer.Spans)
}

func TestConsumerBatchesSeqWithMarkError(t *testing.T) {
	c, _, _, tracer := newTestConsumer()
	fetches := fetchesParts(
		part(0, rec(0, 1), rec(0, 2)),
		part(1, rec(1, 5)),
	)
	wantErr := errors.New("batch seq boom")

	var batches int
	for ctx, recs := range c.Batches(context.Background(), fetches) {
		batches++
		if recs[0].Partition == 0 {
			MarkError(ctx, wantErr)
		}
	}

	assert.Equal(t, 2, batches)
	require.Len(t, tracer.Spans, 2)
	assert.Equal(t, observability.SpanStatusError, tracer.Spans[0].Status)
	assert.Equal(t, observability.SpanStatusOK, tracer.Spans[1].Status)
}

func TestConsumerBatchesSeqBreak(t *testing.T) {
	c, _, _, tracer := newTestConsumer()
	fetches := fetchesParts(
		part(0, rec(0, 1)),
		part(1, rec(1, 2)),
		part(2, rec(2, 3)),
	)

	var batches int
	for range c.Batches(context.Background(), fetches) {
		batches++
		break
	}

	assert.Equal(t, 1, batches)
	// Спан первого батча завершён несмотря на break, остальные не открыты.
	require.Len(t, tracer.Spans, 1)
	assert.True(t, tracer.Spans[0].Ended)
}
