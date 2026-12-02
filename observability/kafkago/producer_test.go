package observabilitykafkago

import (
	"context"
	"errors"
	"testing"

	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/TraumTech/stapel-go/observability"
	"github.com/TraumTech/stapel-go/observability/apitest"
)

// fakeWriter — тестовая реализация writer: запоминает переданные сообщения и
// возвращает заданную ошибку.
type fakeWriter struct {
	got []kafka.Message
	err error
}

func (w *fakeWriter) WriteMessages(_ context.Context, msgs ...kafka.Message) error {
	w.got = append(w.got, msgs...)
	return w.err
}

func newTestProducer(defaultTopic string) (*Producer, *apitest.Logger, *apitest.Metrics, *apitest.Tracer) {
	logger := &apitest.Logger{}
	metrics := apitest.NewMetrics()
	tracer := &apitest.Tracer{}
	obs := observability.New("test", "test", logger, metrics, tracer)
	return NewProducer(obs, defaultTopic), logger, metrics, tracer
}

// injectingPropagator кладёт в carrier фиксированный заголовок — для проверки,
// что Producer инжектит trace-контекст в исходящие сообщения.
type injectingPropagator struct{}

func (injectingPropagator) Inject(_ context.Context, c observability.TextMapCarrier) {
	c.Set("x-trace", "1")
}

func (injectingPropagator) Extract(ctx context.Context, _ observability.TextMapCarrier) context.Context {
	return ctx
}

func TestProducerWriteMessagesSuccess(t *testing.T) {
	prev := observability.GetPropagator()
	observability.SetPropagator(injectingPropagator{})
	defer observability.SetPropagator(prev)

	p, _, metrics, tracer := newTestProducer("orders")
	w := &fakeWriter{}

	err := p.WriteMessages(context.Background(), w,
		kafka.Message{Value: []byte("a")},
		kafka.Message{Value: []byte("b")},
	)
	require.NoError(t, err)

	// Оба сообщения отправлены writer'у с инжектированным trace-заголовком.
	require.Len(t, w.got, 2)
	for _, m := range w.got {
		assert.Equal(t, "1", string(headerValue(m.Headers, "x-trace")))
	}

	require.Len(t, tracer.Spans, 2)
	assert.Equal(t, observability.SpanKindProducer, tracer.Spans[0].Kind)
	assert.Equal(t, observability.SpanStatusOK, tracer.Spans[0].Status)
	assert.True(t, tracer.Spans[0].Ended)

	calls := metrics.Counters["kafka_produce_records_total"].Calls
	require.Len(t, calls, 2)
	assert.Contains(t, calls[0].Attrs, observability.KeyValue{Key: "topic", Value: "orders"})
	assert.Contains(t, calls[0].Attrs, observability.KeyValue{Key: "status", Value: "ok"})
	assert.Len(t, metrics.Histograms["kafka_produce_duration_seconds"].Calls, 2)
}

func TestProducerWriteMessagesPerMessageError(t *testing.T) {
	p, logger, metrics, tracer := newTestProducer("orders")
	boom := errors.New("write boom")
	// kafka.WriteErrors — ошибка по индексу сообщения: первое ок, второе с ошибкой.
	w := &fakeWriter{err: kafka.WriteErrors{nil, boom}}

	err := p.WriteMessages(context.Background(), w,
		kafka.Message{Value: []byte("a")},
		kafka.Message{Value: []byte("b")},
	)
	// Исходная ошибка writer'а возвращается как есть.
	var werr kafka.WriteErrors
	require.ErrorAs(t, err, &werr)

	require.Len(t, tracer.Spans, 2)
	assert.Equal(t, observability.SpanStatusOK, tracer.Spans[0].Status)
	assert.Equal(t, observability.SpanStatusError, tracer.Spans[1].Status)

	calls := metrics.Counters["kafka_produce_records_total"].Calls
	require.Len(t, calls, 2)
	assert.Contains(t, calls[0].Attrs, observability.KeyValue{Key: "status", Value: "ok"})
	assert.Contains(t, calls[1].Attrs, observability.KeyValue{Key: "status", Value: "error"})

	// Первое сообщение залогировано как успех, второе — как ошибка.
	require.Len(t, logger.Entries, 2)
	assert.Equal(t, "error", logger.Entries[1].Level)
}

func TestProducerWriteMessagesSingleErrorAppliesToAll(t *testing.T) {
	p, _, metrics, tracer := newTestProducer("orders")
	w := &fakeWriter{err: context.Canceled}

	err := p.WriteMessages(context.Background(), w,
		kafka.Message{Value: []byte("a")},
		kafka.Message{Value: []byte("b")},
	)
	assert.ErrorIs(t, err, context.Canceled)

	// Ошибка не kafka.WriteErrors — относится ко всем сообщениям вызова.
	require.Len(t, tracer.Spans, 2)
	assert.Equal(t, observability.SpanStatusError, tracer.Spans[0].Status)
	assert.Equal(t, observability.SpanStatusError, tracer.Spans[1].Status)

	calls := metrics.Counters["kafka_produce_records_total"].Calls
	require.Len(t, calls, 2)
	for _, c := range calls {
		assert.Contains(t, c.Attrs, observability.KeyValue{Key: "status", Value: "error"})
	}
}

func TestProducerWriteMessagesPerMessageTopic(t *testing.T) {
	p, _, metrics, _ := newTestProducer("")
	w := &fakeWriter{}

	err := p.WriteMessages(context.Background(), w,
		kafka.Message{Topic: "orders", Value: []byte("a")},
		kafka.Message{Topic: "payments", Value: []byte("b")},
	)
	require.NoError(t, err)

	calls := metrics.Counters["kafka_produce_records_total"].Calls
	require.Len(t, calls, 2)
	assert.Contains(t, calls[0].Attrs, observability.KeyValue{Key: "topic", Value: "orders"})
	assert.Contains(t, calls[1].Attrs, observability.KeyValue{Key: "topic", Value: "payments"})
}

func headerValue(headers []kafka.Header, key string) []byte {
	for _, h := range headers {
		if h.Key == key {
			return h.Value
		}
	}
	return nil
}
