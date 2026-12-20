package observabilityfranzgo

import (
	"context"
	"net"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/TraumTech/stapel-go/observability"
)

// Hooks реализует набор kgo.Hook и собирает телеметрию транспортного слоя:
// метрики батчей, брокерных соединений, throttling'а и ошибок consumer-группы.
// Подключается к клиенту через kgo.WithHooks(hooks).
//
// Слой записей (спан/метрика/лог на каждую produce/consume запись) реализуют
// Producer и Consumer — Hooks их не дублирует.
type Hooks struct {
	logger  observability.Logger
	metrics *hookMetrics
}

// NewHooks создаёт Hooks из Observer.
func NewHooks(obs observability.Observer, _ ...Option) *Hooks {
	return &Hooks{
		logger:  obs,
		metrics: newHookMetrics(obs),
	}
}

type hookMetrics struct {
	produceBatchRecords      observability.Counter
	produceUncompressedBytes observability.Counter
	produceCompressedBytes   observability.Counter
	fetchBatchRecords        observability.Counter
	fetchUncompressedBytes   observability.Counter
	fetchCompressedBytes     observability.Counter

	brokerConnects    observability.Counter
	brokerDisconnects observability.Counter
	brokerWriteBytes  observability.Counter
	brokerReadBytes   observability.Counter
	brokerWriteDur    observability.Histogram
	brokerReadDur     observability.Histogram
	brokerThrottleDur observability.Histogram

	groupErrors observability.Counter
}

func newHookMetrics(m observability.Metrics) *hookMetrics {
	topic := observability.WithLabels("topic")
	node := observability.WithLabels("node")
	nodeStatus := observability.WithLabels("node", "status")
	buckets := observability.WithBuckets(defaultBuckets)

	return &hookMetrics{
		produceBatchRecords: m.Counter("kafka_produce_batch_records_total",
			observability.WithHelp("Number of records in successfully produced batches"), topic),
		produceUncompressedBytes: m.Counter("kafka_produce_uncompressed_bytes_total",
			observability.WithHelp("Uncompressed bytes of batches produced to Kafka"), topic),
		produceCompressedBytes: m.Counter("kafka_produce_compressed_bytes_total",
			observability.WithHelp("Compressed bytes of batches produced to Kafka"), topic),
		fetchBatchRecords: m.Counter("kafka_fetch_batch_records_total",
			observability.WithHelp("Number of records in fetched batches"), topic),
		fetchUncompressedBytes: m.Counter("kafka_fetch_uncompressed_bytes_total",
			observability.WithHelp("Uncompressed bytes of batches fetched from Kafka"), topic),
		fetchCompressedBytes: m.Counter("kafka_fetch_compressed_bytes_total",
			observability.WithHelp("Compressed bytes of batches fetched from Kafka"), topic),

		brokerConnects: m.Counter("kafka_broker_connects_total",
			observability.WithHelp("Number of broker connection attempts"), nodeStatus),
		brokerDisconnects: m.Counter("kafka_broker_disconnects_total",
			observability.WithHelp("Number of broker disconnects"), node),
		brokerWriteBytes: m.Counter("kafka_broker_write_bytes_total",
			observability.WithHelp("Bytes written to the broker"), node),
		brokerReadBytes: m.Counter("kafka_broker_read_bytes_total",
			observability.WithHelp("Bytes read from the broker"), node),
		brokerWriteDur: m.Histogram("kafka_broker_write_duration_seconds",
			observability.WithHelp("Duration of writing a request to the broker in seconds"), node, buckets),
		brokerReadDur: m.Histogram("kafka_broker_read_duration_seconds",
			observability.WithHelp("Duration of reading a broker response in seconds"), node, buckets),
		brokerThrottleDur: m.Histogram("kafka_broker_throttle_duration_seconds",
			observability.WithHelp("Duration of throttling by the broker in seconds"), node, buckets),

		groupErrors: m.Counter("kafka_group_errors_total",
			observability.WithHelp("Number of consumer group management errors")),
	}
}

func nodeAttr(meta kgo.BrokerMetadata) observability.KeyValue {
	return observability.KeyValue{Key: "node", Value: strconv.Itoa(int(meta.NodeID))}
}

func topicAttr(topic string) observability.KeyValue {
	return observability.KeyValue{Key: "topic", Value: topic}
}

// --- Батчи (produce/consume) ---

func (h *Hooks) OnProduceBatchWritten(_ kgo.BrokerMetadata, topic string, _ int32, m kgo.ProduceBatchMetrics) {
	ctx := context.Background()
	attr := topicAttr(topic)
	h.metrics.produceBatchRecords.Add(ctx, float64(m.NumRecords), attr)
	h.metrics.produceUncompressedBytes.Add(ctx, float64(m.UncompressedBytes), attr)
	h.metrics.produceCompressedBytes.Add(ctx, float64(m.CompressedBytes), attr)
}

func (h *Hooks) OnFetchBatchRead(_ kgo.BrokerMetadata, topic string, _ int32, m kgo.FetchBatchMetrics) {
	ctx := context.Background()
	attr := topicAttr(topic)
	h.metrics.fetchBatchRecords.Add(ctx, float64(m.NumRecords), attr)
	h.metrics.fetchUncompressedBytes.Add(ctx, float64(m.UncompressedBytes), attr)
	h.metrics.fetchCompressedBytes.Add(ctx, float64(m.CompressedBytes), attr)
}

// --- Брокерные соединения ---

func (h *Hooks) OnBrokerConnect(meta kgo.BrokerMetadata, _ time.Duration, _ net.Conn, err error) {
	ctx := context.Background()
	node := nodeAttr(meta)
	h.metrics.brokerConnects.Inc(ctx, node, observability.KeyValue{Key: "status", Value: statusFromErr(err)})
	if err != nil {
		h.logger.Error(ctx, "kafka broker connect failed",
			observability.Int("node", int(meta.NodeID)),
			observability.String("host", meta.Host),
			observability.Err(err),
		)
	}
}

func (h *Hooks) OnBrokerDisconnect(meta kgo.BrokerMetadata, _ net.Conn) {
	ctx := context.Background()
	h.metrics.brokerDisconnects.Inc(ctx, nodeAttr(meta))
	h.logger.Debug(ctx, "kafka broker disconnected",
		observability.Int("node", int(meta.NodeID)),
		observability.String("host", meta.Host),
	)
}

func (h *Hooks) OnBrokerWrite(meta kgo.BrokerMetadata, _ int16, bytesWritten int, _, timeToWrite time.Duration, _ error) {
	ctx := context.Background()
	node := nodeAttr(meta)
	h.metrics.brokerWriteBytes.Add(ctx, float64(bytesWritten), node)
	h.metrics.brokerWriteDur.Observe(ctx, timeToWrite.Seconds(), node)
}

func (h *Hooks) OnBrokerRead(meta kgo.BrokerMetadata, _ int16, bytesRead int, _, timeToRead time.Duration, _ error) {
	ctx := context.Background()
	node := nodeAttr(meta)
	h.metrics.brokerReadBytes.Add(ctx, float64(bytesRead), node)
	h.metrics.brokerReadDur.Observe(ctx, timeToRead.Seconds(), node)
}

func (h *Hooks) OnBrokerThrottle(meta kgo.BrokerMetadata, throttleInterval time.Duration, _ bool) {
	ctx := context.Background()
	h.metrics.brokerThrottleDur.Observe(ctx, throttleInterval.Seconds(), nodeAttr(meta))
	if throttleInterval > 0 {
		h.logger.Warn(ctx, "kafka broker throttled",
			observability.Int("node", int(meta.NodeID)),
			observability.Duration("throttle", throttleInterval),
		)
	}
}

// --- Consumer-группа ---

func (h *Hooks) OnGroupManageError(err error) {
	ctx := context.Background()
	h.metrics.groupErrors.Inc(ctx)
	h.logger.Error(ctx, "kafka group management error", observability.Err(err))
}

// Compile-time checks: Hooks реализует поддерживаемые kgo.Hook интерфейсы.
//
// HookBrokerE2E намеренно не реализуется: он дублирует OnBrokerWrite/OnBrokerRead
// и привёл бы к двойному учёту байтов.
var (
	_ kgo.HookProduceBatchWritten = (*Hooks)(nil)
	_ kgo.HookFetchBatchRead      = (*Hooks)(nil)
	_ kgo.HookBrokerConnect       = (*Hooks)(nil)
	_ kgo.HookBrokerDisconnect    = (*Hooks)(nil)
	_ kgo.HookBrokerWrite         = (*Hooks)(nil)
	_ kgo.HookBrokerRead          = (*Hooks)(nil)
	_ kgo.HookBrokerThrottle      = (*Hooks)(nil)
	_ kgo.HookGroupManageError    = (*Hooks)(nil)
)
