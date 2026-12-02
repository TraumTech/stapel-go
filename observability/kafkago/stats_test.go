package observabilitykafkago

import (
	"context"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/TraumTech/stapel-go/observability"
	"github.com/TraumTech/stapel-go/observability/apitest"
)

func newTestObs() (observability.Observer, *apitest.Metrics) {
	metrics := apitest.NewMetrics()
	obs := observability.New("test", "test", &apitest.Logger{}, metrics, &apitest.Tracer{})
	return obs, metrics
}

type fakeWriterStats struct{ s kafka.WriterStats }

func (f fakeWriterStats) Stats() kafka.WriterStats { return f.s }

type fakeReaderStats struct{ s kafka.ReaderStats }

func (f fakeReaderStats) Stats() kafka.ReaderStats { return f.s }

// cancelledCtx даёт уже отменённый контекст: StatsReporter.Run по нему делает
// ровно один (финальный) снимок Stats() и завершается.
func cancelledCtx() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}

func TestWriterStatsReporter(t *testing.T) {
	obs, metrics := newTestObs()
	src := fakeWriterStats{s: kafka.WriterStats{
		Topic:     "orders",
		Writes:    3,
		Messages:  10,
		Bytes:     100,
		Errors:    1,
		Retries:   2,
		BatchTime: kafka.DurationStats{Avg: 5 * time.Millisecond},
		BatchSize: kafka.SummaryStats{Avg: 4},
	}}

	r := newWriterStatsReporter(obs, src)
	require.NoError(t, r.Run(cancelledCtx()))

	assert.Equal(t, float64(3), metrics.Counters["kafka_writer_writes_total"].Calls[0].Value)
	assert.Equal(t, float64(10), metrics.Counters["kafka_writer_messages_total"].Calls[0].Value)
	assert.Equal(t, float64(100), metrics.Counters["kafka_writer_message_bytes_total"].Calls[0].Value)
	assert.Equal(t, float64(1), metrics.Counters["kafka_writer_errors_total"].Calls[0].Value)
	assert.Equal(t, float64(2), metrics.Counters["kafka_writer_retries_total"].Calls[0].Value)
	assert.Contains(t, metrics.Counters["kafka_writer_messages_total"].Calls[0].Attrs,
		observability.KeyValue{Key: "topic", Value: "orders"})

	assert.Equal(t, 0.005, metrics.Gauges["kafka_writer_batch_seconds_avg"].Calls[0].Value)
	assert.Equal(t, float64(4), metrics.Gauges["kafka_writer_batch_size_avg"].Calls[0].Value)
}

func TestReaderStatsReporter(t *testing.T) {
	obs, metrics := newTestObs()
	src := fakeReaderStats{s: kafka.ReaderStats{
		Topic:     "orders",
		Partition: "2",
		Fetches:   5,
		Messages:  7,
		Bytes:     70,
		Errors:    1,
		Offset:    99,
		Lag:       42,
	}}

	r := newReaderStatsReporter(obs, src, "g1")
	require.NoError(t, r.Run(cancelledCtx()))

	assert.Equal(t, float64(5), metrics.Counters["kafka_reader_fetches_total"].Calls[0].Value)
	assert.Equal(t, float64(7), metrics.Counters["kafka_reader_messages_total"].Calls[0].Value)
	assert.Equal(t, float64(99), metrics.Gauges["kafka_reader_offset"].Calls[0].Value)

	// Лаг публикуется в kafka_consumer_lag с group/topic/partition.
	lag := metrics.Gauges["kafka_consumer_lag"].Calls
	require.Len(t, lag, 1)
	assert.Equal(t, float64(42), lag[0].Value)
	assert.Contains(t, lag[0].Attrs, observability.KeyValue{Key: "group", Value: "g1"})
	assert.Contains(t, lag[0].Attrs, observability.KeyValue{Key: "topic", Value: "orders"})
	assert.Contains(t, lag[0].Attrs, observability.KeyValue{Key: "partition", Value: "2"})
}
