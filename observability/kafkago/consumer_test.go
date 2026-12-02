package observabilitykafkago

import (
	"context"
	"errors"
	"io"
	"testing"

	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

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

func msg(partition int, offset int64) kafka.Message {
	return kafka.Message{Topic: "orders", Partition: partition, Offset: offset, Value: []byte("v")}
}

// fakeReader выдаёт заранее заданные сообщения, затем stopErr (по умолчанию
// io.EOF), останавливая цикловые хелперы.
type fakeReader struct {
	msgs    []kafka.Message
	i       int
	stopErr error
}

func (r *fakeReader) FetchMessage(_ context.Context) (kafka.Message, error) {
	if r.i >= len(r.msgs) {
		if r.stopErr != nil {
			return kafka.Message{}, r.stopErr
		}
		return kafka.Message{}, io.EOF
	}
	m := r.msgs[r.i]
	r.i++
	return m, nil
}

func TestConsumerStart(t *testing.T) {
	c, _, metrics, tracer := newTestConsumer()
	m := msg(3, 42)

	ctx, finish := c.Start(context.Background(), &m)
	assert.NotNil(t, ctx)
	finish(nil)

	require.Len(t, tracer.Spans, 1)
	span := tracer.Spans[0]
	assert.Equal(t, observability.SpanKindConsumer, span.Kind)
	assert.True(t, span.Ended)
	assert.Equal(t, 3, span.Attributes["messaging.kafka.partition"])
	assert.Equal(t, int64(42), span.Attributes["messaging.kafka.offset"])
	assert.Len(t, metrics.Histograms["kafka_consume_duration_seconds"].Calls, 1)
	require.Len(t, metrics.Counters["kafka_consume_records_total"].Calls, 1)
}

func TestConsumerConsumeSuccess(t *testing.T) {
	c, _, metrics, tracer := newTestConsumer()
	r := &fakeReader{msgs: []kafka.Message{msg(0, 1), msg(0, 2)}}

	var seen int
	err := c.Consume(context.Background(), r, func(_ context.Context, _ *kafka.Message) error {
		seen++
		return nil
	})
	assert.ErrorIs(t, err, io.EOF)
	assert.Equal(t, 2, seen)

	require.Len(t, tracer.Spans, 2)
	assert.Equal(t, observability.SpanStatusOK, tracer.Spans[0].Status)

	calls := metrics.Counters["kafka_consume_records_total"].Calls
	require.Len(t, calls, 2)
	assert.Contains(t, calls[0].Attrs, observability.KeyValue{Key: "status", Value: "ok"})
}

func TestConsumerConsumeError(t *testing.T) {
	c, logger, metrics, tracer := newTestConsumer()
	r := &fakeReader{msgs: []kafka.Message{msg(0, 1)}}
	wantErr := errors.New("handler boom")

	err := c.Consume(context.Background(), r, func(_ context.Context, _ *kafka.Message) error {
		return wantErr
	})
	assert.ErrorIs(t, err, io.EOF)

	require.Len(t, tracer.Spans, 1)
	assert.Equal(t, observability.SpanStatusError, tracer.Spans[0].Status)
	assert.Equal(t, []error{wantErr}, tracer.Spans[0].Errors)

	calls := metrics.Counters["kafka_consume_records_total"].Calls
	require.Len(t, calls, 1)
	assert.Contains(t, calls[0].Attrs, observability.KeyValue{Key: "status", Value: "error"})

	require.NotEmpty(t, logger.Entries)
	assert.Equal(t, "error", logger.Entries[0].Level)
}

func TestConsumerConsumePanicRecovered(t *testing.T) {
	c, _, metrics, tracer := newTestConsumer()
	r := &fakeReader{msgs: []kafka.Message{msg(0, 1), msg(0, 2)}}

	var seen int
	require.NotPanics(t, func() {
		_ = c.Consume(context.Background(), r, func(_ context.Context, m *kafka.Message) error {
			seen++
			if m.Offset == 1 {
				panic("handler boom")
			}
			return nil
		})
	})

	// Паника первого сообщения не прервала обход — второе обработано.
	assert.Equal(t, 2, seen)
	require.Len(t, tracer.Spans, 2)
	assert.Equal(t, observability.SpanStatusError, tracer.Spans[0].Status)
	assert.Equal(t, observability.SpanStatusOK, tracer.Spans[1].Status)

	require.Len(t, tracer.Spans[0].Errors, 1)
	var perr *panicError
	require.ErrorAs(t, tracer.Spans[0].Errors[0], &perr)
	assert.Equal(t, "handler boom", perr.value)
	assert.NotEmpty(t, perr.Stack())

	// Отдельный счётчик паник: одна паника, controller=kafka, method=topic.
	panicCalls := metrics.Counters["controller_panics_recovered_total"].Calls
	require.Len(t, panicCalls, 1)
	assert.Contains(t, panicCalls[0].Attrs, observability.KeyValue{Key: "controller", Value: "kafka"})
	assert.Contains(t, panicCalls[0].Attrs, observability.KeyValue{Key: "method", Value: "orders"})
}

func TestConsumerConsumePanicUnwrapsError(t *testing.T) {
	c, _, _, tracer := newTestConsumer()
	r := &fakeReader{msgs: []kafka.Message{msg(0, 1)}}
	wantErr := errors.New("typed boom")

	require.NotPanics(t, func() {
		_ = c.Consume(context.Background(), r, func(_ context.Context, _ *kafka.Message) error {
			panic(wantErr)
		})
	})

	require.Len(t, tracer.Spans, 1)
	require.Len(t, tracer.Spans[0].Errors, 1)
	assert.ErrorIs(t, tracer.Spans[0].Errors[0], wantErr)
}

func TestConsumerMessagesSeqWithMarkError(t *testing.T) {
	c, _, _, tracer := newTestConsumer()
	r := &fakeReader{msgs: []kafka.Message{msg(0, 1), msg(0, 2)}}
	wantErr := errors.New("seq boom")

	var seen int
	for ctx, m := range c.Messages(context.Background(), r) {
		seen++
		if m.Offset == 1 {
			MarkError(ctx, wantErr)
		}
	}

	assert.Equal(t, 2, seen)
	require.Len(t, tracer.Spans, 2)
	assert.Equal(t, observability.SpanStatusError, tracer.Spans[0].Status)
	assert.Equal(t, observability.SpanStatusOK, tracer.Spans[1].Status)
}

func TestConsumerMessagesSeqBreak(t *testing.T) {
	c, _, _, tracer := newTestConsumer()
	r := &fakeReader{msgs: []kafka.Message{msg(0, 1), msg(0, 2), msg(0, 3)}}

	var seen int
	for range c.Messages(context.Background(), r) {
		seen++
		break
	}

	assert.Equal(t, 1, seen)
	// Спан первого сообщения завершён несмотря на break, остальные не открыты.
	require.Len(t, tracer.Spans, 1)
	assert.True(t, tracer.Spans[0].Ended)
}

func TestConsumerStartBatch(t *testing.T) {
	c, _, metrics, tracer := newTestConsumer()
	msgs := []kafka.Message{msg(3, 41), msg(3, 42)}

	ctx, finish := c.StartBatch(context.Background(), msgs)
	assert.NotNil(t, ctx)
	finish(nil)

	require.Len(t, tracer.Spans, 1)
	span := tracer.Spans[0]
	assert.Equal(t, "kafka receive batch orders", span.Name)
	assert.True(t, span.Ended)
	assert.Equal(t, 3, span.Attributes["messaging.kafka.partition"])
	assert.Equal(t, 2, span.Attributes["messaging.batch.size"])

	// Сообщения батча учтены в общем счётчике записей (+size).
	recCalls := metrics.Counters["kafka_consume_records_total"].Calls
	require.Len(t, recCalls, 1)
	assert.Equal(t, float64(2), recCalls[0].Value)
	// Сам батч учтён отдельным счётчиком батчей (+1).
	batchCalls := metrics.Counters["kafka_consume_batches_total"].Calls
	require.Len(t, batchCalls, 1)
	assert.Equal(t, float64(1), batchCalls[0].Value)
	assert.Len(t, metrics.Histograms["kafka_consume_batch_duration_seconds"].Calls, 1)
}

func TestConsumerStartBatchEmpty(t *testing.T) {
	c, _, _, tracer := newTestConsumer()

	ctx := context.Background()
	gotCtx, finish := c.StartBatch(ctx, nil)
	assert.Equal(t, ctx, gotCtx)
	finish(nil) // no-op, не должен паниковать

	assert.Empty(t, tracer.Spans)
}

func TestConsumerConsumeBatchSuccess(t *testing.T) {
	c, _, metrics, tracer := newTestConsumer()
	msgs := []kafka.Message{msg(0, 1), msg(0, 2), msg(0, 3)}

	var got int
	err := c.ConsumeBatch(context.Background(), msgs, func(_ context.Context, recs []kafka.Message) error {
		got = len(recs)
		return nil
	})
	require.NoError(t, err)
	assert.Equal(t, 3, got)

	require.Len(t, tracer.Spans, 1)
	assert.Equal(t, observability.SpanStatusOK, tracer.Spans[0].Status)

	recCalls := metrics.Counters["kafka_consume_records_total"].Calls
	require.Len(t, recCalls, 1)
	assert.Equal(t, float64(3), recCalls[0].Value)
	assert.Contains(t, recCalls[0].Attrs, observability.KeyValue{Key: "status", Value: "ok"})
	require.Len(t, metrics.Counters["kafka_consume_batches_total"].Calls, 1)
}

func TestConsumerConsumeBatchError(t *testing.T) {
	c, logger, metrics, tracer := newTestConsumer()
	msgs := []kafka.Message{msg(0, 1), msg(0, 2)}
	wantErr := errors.New("batch boom")

	err := c.ConsumeBatch(context.Background(), msgs, func(_ context.Context, _ []kafka.Message) error {
		return wantErr
	})
	assert.ErrorIs(t, err, wantErr)

	require.Len(t, tracer.Spans, 1)
	assert.Equal(t, observability.SpanStatusError, tracer.Spans[0].Status)

	recCalls := metrics.Counters["kafka_consume_records_total"].Calls
	require.Len(t, recCalls, 1)
	assert.Equal(t, float64(2), recCalls[0].Value)
	assert.Contains(t, recCalls[0].Attrs, observability.KeyValue{Key: "status", Value: "error"})

	require.NotEmpty(t, logger.Entries)
	assert.Equal(t, "kafka consume batch failed", logger.Entries[0].Msg)
}

func TestConsumerConsumeBatchPanicRecovered(t *testing.T) {
	c, _, metrics, tracer := newTestConsumer()
	msgs := []kafka.Message{msg(0, 1), msg(0, 2)}

	require.NotPanics(t, func() {
		err := c.ConsumeBatch(context.Background(), msgs, func(_ context.Context, _ []kafka.Message) error {
			panic("batch boom")
		})
		var perr *panicError
		require.ErrorAs(t, err, &perr)
	})

	require.Len(t, tracer.Spans, 1)
	assert.Equal(t, observability.SpanStatusError, tracer.Spans[0].Status)

	panicCalls := metrics.Counters["controller_panics_recovered_total"].Calls
	require.Len(t, panicCalls, 1)
	assert.Contains(t, panicCalls[0].Attrs, observability.KeyValue{Key: "controller", Value: "kafka"})
}

func TestConsumerBatchSpanLinks(t *testing.T) {
	c, _, _, tracer := newTestConsumer()
	msgs := []kafka.Message{msg(0, 1), msg(0, 2), msg(0, 3)}

	_, finish := c.StartBatch(context.Background(), msgs)
	finish(nil)

	require.Len(t, tracer.Spans, 1)
	// Батч-спан линкуется на producer-спан каждого сообщения пачки.
	assert.Equal(t, len(msgs), tracer.Spans[0].Links)
}

func TestConsumerConsumeBatchEmpty(t *testing.T) {
	c, _, _, tracer := newTestConsumer()

	var called bool
	err := c.ConsumeBatch(context.Background(), nil, func(_ context.Context, _ []kafka.Message) error {
		called = true
		return nil
	})
	require.NoError(t, err)
	assert.False(t, called)
	assert.Empty(t, tracer.Spans)
}
