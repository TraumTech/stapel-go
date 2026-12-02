//go:build integration

package franzgo_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tckafka "github.com/testcontainers/testcontainers-go/modules/kafka"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/TraumTech/stapel-go/observability"
	"github.com/TraumTech/stapel-go/observability/apitest"
	"github.com/TraumTech/stapel-go/observability/franzgo"
)

const (
	kafkaImage = "confluentinc/confluent-local:7.5.0"
	topic      = "orders"
	group      = "obs-integration-group"
)

// traceKey/traceHeader + testPropagator проверяют сквозную пропагацию
// trace-контекста через заголовки Kafka-записи: значение из контекста при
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

// TestProduceConsumeRoundTrip поднимает реальную Kafka, отправляет запись через
// инструментированный Producer и читает её инструментированным Consumer'ом,
// проверяя: round-trip значения, сквозную пропагацию trace-контекста,
// метрики/спаны слоя записей и метрики слоя транспорта (Hooks).
func TestProduceConsumeRoundTrip(t *testing.T) {
	ctx := context.Background()
	brokers := startKafka(t, ctx)

	observability.SetPropagator(testPropagator{})

	logger := &apitest.Logger{}
	metrics := apitest.NewMetrics()
	tracer := &apitest.Tracer{}
	obs := observability.New("integration", "test", logger, metrics, tracer)

	hooks := observabilityfranzgo.NewHooks(obs)
	producer := observabilityfranzgo.NewProducer(obs)
	consumer := observabilityfranzgo.NewConsumer(obs)

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumerGroup(group),
		kgo.AllowAutoTopicCreation(),
		kgo.WithHooks(hooks),
	)
	require.NoError(t, err)
	defer cl.Close()

	// Produce с trace-контекстом в контексте.
	produceCtx := context.WithValue(ctx, traceKey{}, "trace-123")
	err = producer.ProduceSync(produceCtx, cl, &kgo.Record{Topic: topic, Value: []byte("hello")})
	require.NoError(t, err, "ProduceSync")

	// Consume с повторными опросами до дедлайна (consumer group + автосоздание
	// топика занимают несколько секунд).
	var (
		got      *kgo.Record
		gotTrace string
	)
	deadline := time.Now().Add(60 * time.Second)
	for got == nil && time.Now().Before(deadline) {
		pollCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		fetches := cl.PollFetches(pollCtx)
		cancel()

		consumer.Iterate(ctx, fetches, func(rctx context.Context, r *kgo.Record) error {
			got = r
			gotTrace, _ = rctx.Value(traceKey{}).(string)
			return nil
		})
	}

	require.NotNil(t, got, "запись должна быть прочитана")
	assert.Equal(t, "hello", string(got.Value))
	assert.Equal(t, "trace-123", gotTrace, "trace-контекст должен пройти через заголовки Kafka")

	// Слой записей: метрики produce/consume.
	assert.NotEmpty(t, metrics.Counters["kafka_produce_records_total"].Calls)
	assert.NotEmpty(t, metrics.Counters["kafka_consume_records_total"].Calls)

	requireCounterEventually(t, metrics, "kafka_produce_batch_records_total", "OnProduceBatchWritten")
	requireCounterEventually(t, metrics, "kafka_broker_connects_total", "OnBrokerConnect")

	// Спаны обоих видов.
	assert.True(t, hasSpanKind(tracer, observability.SpanKindProducer), "producer span")
	assert.True(t, hasSpanKind(tracer, observability.SpanKindConsumer), "consumer span")
}

func requireCounterEventually(t *testing.T, metrics *apitest.Metrics, name, msg string) {
	t.Helper()
	require.Eventually(t, func() bool {
		c := metrics.Counters[name]
		return c != nil && c.CallCount() > 0
	}, 10*time.Second, 50*time.Millisecond, msg)
}

func hasSpanKind(tracer *apitest.Tracer, kind observability.SpanKind) bool {
	for _, s := range tracer.Spans {
		if s.Kind == kind {
			return true
		}
	}
	return false
}
