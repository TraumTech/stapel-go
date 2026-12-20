package observabilitykafkago

import (
	"context"
	"time"

	"github.com/TraumTech/stapel-go/observability"
)

var defaultBuckets = []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

// controllerName — значение лейбла controller в счётчике паник контроллеров.
// Для consumer'а в лейбл method кладётся топик.
const controllerName = "kafka"

func statusFromErr(err error) string {
	if err != nil {
		return "error"
	}
	return "ok"
}

func topicStatusAttrs(topic, status string) []observability.KeyValue {
	return []observability.KeyValue{
		{Key: "topic", Value: topic},
		{Key: "status", Value: status},
	}
}

// producerMetrics записывает метрики отправки сообщений.
type producerMetrics struct {
	records  observability.Counter
	duration observability.Histogram
}

func newProducerMetrics(metrics observability.Metrics) *producerMetrics {
	labels := observability.WithLabels("topic", "status")
	return &producerMetrics{
		records: metrics.Counter("kafka_produce_records_total",
			observability.WithHelp("Number of records sent to Kafka"),
			labels,
		),
		duration: metrics.Histogram("kafka_produce_duration_seconds",
			observability.WithHelp("Duration of sending a record to Kafka in seconds"),
			labels,
			observability.WithBuckets(defaultBuckets),
		),
	}
}

func (m *producerMetrics) record(ctx context.Context, topic string, dur time.Duration, err error) {
	attrs := topicStatusAttrs(topic, statusFromErr(err))
	m.records.Inc(ctx, attrs...)
	m.duration.Observe(ctx, dur.Seconds(), attrs...)
}

// consumerMetrics записывает метрики обработки записей и батчей.
type consumerMetrics struct {
	records       observability.Counter
	duration      observability.Histogram
	batches       observability.Counter
	batchDuration observability.Histogram
	panics        observability.Counter
}

func newConsumerMetrics(metrics observability.Metrics) *consumerMetrics {
	labels := observability.WithLabels("topic", "status")
	return &consumerMetrics{
		records: metrics.Counter("kafka_consume_records_total",
			observability.WithHelp("Number of records processed from Kafka (including those in batches)"),
			labels,
		),
		duration: metrics.Histogram("kafka_consume_duration_seconds",
			observability.WithHelp("Duration of processing a record from Kafka in seconds"),
			labels,
			observability.WithBuckets(defaultBuckets),
		),
		batches: metrics.Counter("kafka_consume_batches_total",
			observability.WithHelp("Number of record batches processed from Kafka"),
			labels,
		),
		batchDuration: metrics.Histogram("kafka_consume_batch_duration_seconds",
			observability.WithHelp("Duration of processing a record batch from Kafka in seconds"),
			labels,
			observability.WithBuckets(defaultBuckets),
		),
		panics: observability.NewControllerPanicsCounter(metrics),
	}
}

// recordPanic инкрементирует счётчик паник контроллеров для топика.
func (m *consumerMetrics) recordPanic(ctx context.Context, topic string) {
	observability.RecordControllerPanic(ctx, m.panics, controllerName, topic)
}

func (m *consumerMetrics) record(ctx context.Context, topic string, dur time.Duration, err error) {
	attrs := topicStatusAttrs(topic, statusFromErr(err))
	m.records.Inc(ctx, attrs...)
	m.duration.Observe(ctx, dur.Seconds(), attrs...)
}

// recordBatch записывает метрики обработки батча: каждое сообщение батча
// учитывается в общем счётчике records (kafka_consume_records_total) наравне с
// одиночными сообщениями, число самих батчей — в batches, длительность всего
// батча — в batchDuration.
func (m *consumerMetrics) recordBatch(ctx context.Context, topic string, size int, dur time.Duration, err error) {
	attrs := topicStatusAttrs(topic, statusFromErr(err))
	m.records.Add(ctx, float64(size), attrs...)
	m.batches.Inc(ctx, attrs...)
	m.batchDuration.Observe(ctx, dur.Seconds(), attrs...)
}
