//go:build integration

package kafkago_test

import (
	"context"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tckafka "github.com/testcontainers/testcontainers-go/modules/kafka"

	"github.com/TraumTech/stapel-go/observability"
	"github.com/TraumTech/stapel-go/observability/apitest"
	"github.com/TraumTech/stapel-go/observability/kafkago"
)

const (
	kafkaImage = "confluentinc/confluent-local:7.5.0"
	topic      = "orders"
	group      = "obs-integration-group"
)

// traceKey/traceHeader + testPropagator проверяют сквозную пропагацию
// trace-контекста через заголовки Kafka-сообщения: значение из контекста при
// produce должно оказаться в контексте обработчика при consume.
type traceKey struct{}

const traceHeader = "x-obs-trace"

type testPropagator struct{}

func (testPropagator) Inject(ctx context.Context, carrier observability.TextMapCarrier) {
	if v, ok := ctx.Value(traceKey{}).(string); ok && v != "" {
		carrier.Set(traceHeader, v)
	}
}

func (testPropagator) Extract(ctx context.Context, carrier observability.TextMapCarrier) context.Context {
	if v := carrier.Get(traceHeader); v != "" {
		return context.WithValue(ctx, traceKey{}, v)
	}
	return ctx
}

func startKafka(t *testing.T, ctx context.Context) []string {
	t.Helper()

	container, err := tckafka.Run(ctx, kafkaImage, tckafka.WithClusterID("obs-integration"))
	require.NoError(t, err, "запуск Kafka-контейнера")
	t.Cleanup(func() {
		if err := testcontainers.TerminateContainer(container); err != nil {
			t.Logf("terminate kafka container: %v", err)
		}
	})

	brokers, err := container.Brokers(ctx)
	require.NoError(t, err, "получение адресов брокеров")
	require.NotEmpty(t, brokers)

	return brokers
}

// snapshotNow форсирует один снимок Stats() репортёра: по уже отменённому
// контексту StatsReporter.Run делает финальный отчёт и сразу возвращается.
func snapshotNow(t *testing.T, r *observabilitykafkago.StatsReporter) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.NoError(t, r.Run(ctx))
}

// TestProduceConsumeRoundTrip поднимает реальную Kafka, отправляет сообщение
// через инструментированный Producer и читает его инструментированным
// Consumer'ом, проверяя: round-trip значения, сквозную пропагацию
// trace-контекста, метрики/спаны слоя записей и транспортные метрики
// (StatsReporter), включая kafka_consumer_lag.
func TestProduceConsumeRoundTrip(t *testing.T) {
	ctx := context.Background()
	brokers := startKafka(t, ctx)

	observability.SetPropagator(testPropagator{})

	logger := &apitest.Logger{}
	metrics := apitest.NewMetrics()
	tracer := &apitest.Tracer{}
	obs := observability.New("integration", "test", logger, metrics, tracer)

	producer := observabilitykafkago.NewProducer(obs, topic)
	consumer := observabilitykafkago.NewConsumer(obs)

	writer := &kafka.Writer{
		Addr:                   kafka.TCP(brokers...),
		Topic:                  topic,
		Balancer:               &kafka.LeastBytes{},
		RequiredAcks:           kafka.RequireOne,
		AllowAutoTopicCreation: true,
		WriteTimeout:           10 * time.Second,
	}
	defer writer.Close()

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: brokers,
		Topic:   topic,
		GroupID: group,
		MaxWait: time.Second,
	})
	defer reader.Close()

	// Produce с trace-контекстом в контексте. AllowAutoTopicCreation создаёт топик
	// лениво, первый вызов может вернуть «leader not available» — повторяем.
	produceCtx := context.WithValue(ctx, traceKey{}, "trace-123")
	var writeErr error
	for dl := time.Now().Add(30 * time.Second); time.Now().Before(dl); {
		writeErr = producer.WriteMessages(produceCtx, writer, kafka.Message{Value: []byte("hello")})
		if writeErr == nil {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	require.NoError(t, writeErr, "WriteMessages")

	// Consume с повторными опросами до дедлайна (consumer group + автосоздание
	// топика занимают несколько секунд).
	var (
		got      *kafka.Message
		gotTrace string
	)
	deadline := time.Now().Add(60 * time.Second)
	for got == nil && time.Now().Before(deadline) {
		fetchCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		msg, err := reader.FetchMessage(fetchCtx)
		cancel()
		if err != nil {
			continue
		}
		mctx, finish := consumer.Start(ctx, &msg)
		gotTrace, _ = mctx.Value(traceKey{}).(string)
		finish(nil)
		got = &msg
		_ = reader.CommitMessages(ctx, msg)
	}

	require.NotNil(t, got, "сообщение должно быть прочитано")
	assert.Equal(t, "hello", string(got.Value))
	assert.Equal(t, "trace-123", gotTrace, "trace-контекст должен пройти через заголовки Kafka")

	// Слой записей: метрики produce/consume.
	assert.NotEmpty(t, metrics.Counters["kafka_produce_records_total"].Calls)
	assert.NotEmpty(t, metrics.Counters["kafka_consume_records_total"].Calls)

	// Спаны обоих видов.
	assert.True(t, hasSpanKind(tracer, observability.SpanKindProducer), "producer span")
	assert.True(t, hasSpanKind(tracer, observability.SpanKindConsumer), "consumer span")

	// Слой транспорта: снимок Stats() writer'а и reader'а.
	snapshotNow(t, observabilitykafkago.NewWriterStatsReporter(obs, writer))
	assert.NotEmpty(t, metrics.Counters["kafka_writer_messages_total"].Calls, "writer stats")

	snapshotNow(t, observabilitykafkago.NewReaderStatsReporter(obs, reader))
	assert.NotEmpty(t, metrics.Counters["kafka_reader_messages_total"].Calls, "reader stats")
	assert.NotEmpty(t, metrics.Gauges["kafka_consumer_lag"].Calls, "consumer lag gauge")
}

// TestBatchConsume проверяет батч-метрики на реальной Kafka: накопленный срез
// сообщений учитывается как один батч (kafka_consume_batches_total) и по числу
// сообщений в общем kafka_consume_records_total.
func TestBatchConsume(t *testing.T) {
	ctx := context.Background()
	brokers := startKafka(t, ctx)

	observability.SetPropagator(testPropagator{})

	metrics := apitest.NewMetrics()
	tracer := &apitest.Tracer{}
	obs := observability.New("integration", "test", &apitest.Logger{}, metrics, tracer)

	producer := observabilitykafkago.NewProducer(obs, topic)
	consumer := observabilitykafkago.NewConsumer(obs)

	writer := &kafka.Writer{
		Addr:                   kafka.TCP(brokers...),
		Topic:                  topic,
		Balancer:               &kafka.LeastBytes{},
		RequiredAcks:           kafka.RequireOne,
		AllowAutoTopicCreation: true,
		WriteTimeout:           10 * time.Second,
	}
	defer writer.Close()

	const n = 3
	out := make([]kafka.Message, n)
	for i := range out {
		out[i] = kafka.Message{Value: []byte("batch")}
	}
	var writeErr error
	for dl := time.Now().Add(30 * time.Second); time.Now().Before(dl); {
		writeErr = producer.WriteMessages(ctx, writer, out...)
		if writeErr == nil {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	require.NoError(t, writeErr, "WriteMessages")

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: brokers,
		Topic:   topic,
		GroupID: group + "-batch",
		MaxWait: time.Second,
	})
	defer reader.Close()

	// Накапливаем срез из n сообщений и инструментируем его как один батч.
	batch := make([]kafka.Message, 0, n)
	deadline := time.Now().Add(60 * time.Second)
	for len(batch) < n && time.Now().Before(deadline) {
		fetchCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		msg, err := reader.FetchMessage(fetchCtx)
		cancel()
		if err != nil {
			continue
		}
		batch = append(batch, msg)
	}
	require.Len(t, batch, n, "должны прочитать весь батч")

	err := consumer.ConsumeBatch(ctx, batch, func(_ context.Context, msgs []kafka.Message) error {
		assert.Len(t, msgs, n)
		return nil
	})
	require.NoError(t, err)

	// Один батч и n сообщений в общем счётчике записей.
	batchCalls := metrics.Counters["kafka_consume_batches_total"].Calls
	require.Len(t, batchCalls, 1)
	assert.Equal(t, float64(1), batchCalls[0].Value)

	var records float64
	for _, c := range metrics.Counters["kafka_consume_records_total"].Calls {
		records += c.Value
	}
	assert.Equal(t, float64(n), records)

	// Батч-спан линкуется на producer-спан каждого сообщения пачки (по одному
	// link на сообщение).
	var batchSpan *apitest.SpanRecord
	for _, s := range tracer.Spans {
		if s.Kind == observability.SpanKindConsumer && s.Name == "kafka receive batch "+topic {
			batchSpan = s
		}
	}
	require.NotNil(t, batchSpan, "батч-спан должен быть создан")
	assert.Equal(t, n, batchSpan.Links)
}

func hasSpanKind(tracer *apitest.Tracer, kind observability.SpanKind) bool {
	for _, s := range tracer.Spans {
		if s.Kind == kind {
			return true
		}
	}
	return false
}
