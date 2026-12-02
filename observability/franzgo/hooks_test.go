package observabilityfranzgo

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/TraumTech/stapel-go/observability"
	"github.com/TraumTech/stapel-go/observability/apitest"
)

func newTestHooks() (*Hooks, *apitest.Logger, *apitest.Metrics) {
	logger := &apitest.Logger{}
	metrics := apitest.NewMetrics()
	obs := observability.New("test", "test", logger, metrics, &apitest.Tracer{})
	return NewHooks(obs), logger, metrics
}

func TestHooksProduceBatchWritten(t *testing.T) {
	h, _, metrics := newTestHooks()

	h.OnProduceBatchWritten(kgo.BrokerMetadata{NodeID: 1}, "orders", 0, kgo.ProduceBatchMetrics{
		NumRecords:        5,
		UncompressedBytes: 100,
		CompressedBytes:   60,
	})

	records := metrics.Counters["kafka_produce_batch_records_total"].Calls
	require.Len(t, records, 1)
	assert.Equal(t, float64(5), records[0].Value)
	assert.Contains(t, records[0].Attrs, observability.KeyValue{Key: "topic", Value: "orders"})

	assert.Equal(t, float64(100), metrics.Counters["kafka_produce_uncompressed_bytes_total"].Calls[0].Value)
	assert.Equal(t, float64(60), metrics.Counters["kafka_produce_compressed_bytes_total"].Calls[0].Value)
}

func TestHooksFetchBatchRead(t *testing.T) {
	h, _, metrics := newTestHooks()

	h.OnFetchBatchRead(kgo.BrokerMetadata{NodeID: 1}, "orders", 0, kgo.FetchBatchMetrics{
		NumRecords:        3,
		UncompressedBytes: 80,
		CompressedBytes:   80,
	})

	assert.Equal(t, float64(3), metrics.Counters["kafka_fetch_batch_records_total"].Calls[0].Value)
}

func TestHooksBrokerConnectError(t *testing.T) {
	h, logger, metrics := newTestHooks()

	h.OnBrokerConnect(kgo.BrokerMetadata{NodeID: 2, Host: "broker-2"}, time.Second, nil, errors.New("boom"))

	calls := metrics.Counters["kafka_broker_connects_total"].Calls
	require.Len(t, calls, 1)
	assert.Contains(t, calls[0].Attrs, observability.KeyValue{Key: "status", Value: "error"})
	assert.Contains(t, calls[0].Attrs, observability.KeyValue{Key: "node", Value: "2"})

	require.NotEmpty(t, logger.Entries)
	assert.Equal(t, "error", logger.Entries[0].Level)
}

func TestHooksBrokerConnectOK(t *testing.T) {
	h, logger, metrics := newTestHooks()

	h.OnBrokerConnect(kgo.BrokerMetadata{NodeID: 1}, time.Second, nil, nil)

	calls := metrics.Counters["kafka_broker_connects_total"].Calls
	require.Len(t, calls, 1)
	assert.Contains(t, calls[0].Attrs, observability.KeyValue{Key: "status", Value: "ok"})
	assert.Empty(t, logger.Entries)
}

func TestHooksBrokerReadWrite(t *testing.T) {
	h, _, metrics := newTestHooks()
	meta := kgo.BrokerMetadata{NodeID: 1}

	h.OnBrokerWrite(meta, 0, 256, 0, 5*time.Millisecond, nil)
	h.OnBrokerRead(meta, 0, 512, 0, 7*time.Millisecond, nil)

	assert.Equal(t, float64(256), metrics.Counters["kafka_broker_write_bytes_total"].Calls[0].Value)
	assert.Equal(t, float64(512), metrics.Counters["kafka_broker_read_bytes_total"].Calls[0].Value)
	assert.InDelta(t, 0.005, metrics.Histograms["kafka_broker_write_duration_seconds"].Calls[0].Value, 1e-9)
}

func TestHooksThrottle(t *testing.T) {
	h, logger, metrics := newTestHooks()

	h.OnBrokerThrottle(kgo.BrokerMetadata{NodeID: 1}, 250*time.Millisecond, false)

	assert.InDelta(t, 0.25, metrics.Histograms["kafka_broker_throttle_duration_seconds"].Calls[0].Value, 1e-9)
	require.NotEmpty(t, logger.Entries)
	assert.Equal(t, "warn", logger.Entries[0].Level)
}

func TestHooksGroupManageError(t *testing.T) {
	h, logger, metrics := newTestHooks()

	h.OnGroupManageError(errors.New("rebalance failed"))

	assert.Len(t, metrics.Counters["kafka_group_errors_total"].Calls, 1)
	require.NotEmpty(t, logger.Entries)
	assert.Equal(t, "error", logger.Entries[0].Level)
}

// Hooks должен быть валидным kgo.Hook (передаётся в kgo.WithHooks).
func TestHooksImplementsKgoHook(t *testing.T) {
	h, _, _ := newTestHooks()
	var _ kgo.Hook = h
	assert.NotNil(t, kgo.WithHooks(h))
}
