package observabilityredis

import (
	"context"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/TraumTech/stapel-go/observability"
)

var defaultBuckets = []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

// metricsCollector записывает метрики Redis команд и установки соединений.
type metricsCollector struct {
	requests     observability.Counter
	duration     observability.Histogram
	dials        observability.Counter
	dialDuration observability.Histogram
}

func newMetricsCollector(metrics observability.Metrics) *metricsCollector {
	labels := observability.WithLabels("command", "status")
	dialLabels := observability.WithLabels("network", "status")

	return &metricsCollector{
		requests: metrics.Counter("redis_commands_total",
			observability.WithHelp("Количество Redis команд"),
			labels,
		),
		duration: metrics.Histogram("redis_command_duration_seconds",
			observability.WithHelp("Длительность Redis команд в секундах"),
			labels,
			observability.WithBuckets(defaultBuckets),
		),
		dials: metrics.Counter("redis_dials_total",
			observability.WithHelp("Количество установок соединения с Redis"),
			dialLabels,
		),
		dialDuration: metrics.Histogram("redis_dial_duration_seconds",
			observability.WithHelp("Длительность установки соединения с Redis в секундах"),
			dialLabels,
			observability.WithBuckets(defaultBuckets),
		),
	}
}

func (m *metricsCollector) record(ctx context.Context, command string, dur time.Duration, err error) {
	attrs := commandAttrs(command, statusFromErr(err))

	m.requests.Inc(ctx, attrs...)
	m.duration.Observe(ctx, dur.Seconds(), attrs...)
}

// recordDial записывает метрики установки соединения. В отличие от команд,
// у dial нет семантики redis.Nil: любая ошибка — это error.
func (m *metricsCollector) recordDial(ctx context.Context, network string, dur time.Duration, err error) {
	status := "ok"
	if err != nil {
		status = "error"
	}

	attrs := dialAttrs(network, status)

	m.dials.Inc(ctx, attrs...)
	m.dialDuration.Observe(ctx, dur.Seconds(), attrs...)
}

func commandAttrs(command, status string) []observability.KeyValue {
	return []observability.KeyValue{
		{Key: "command", Value: command},
		{Key: "status", Value: status},
	}
}

func dialAttrs(network, status string) []observability.KeyValue {
	return []observability.KeyValue{
		{Key: "network", Value: network},
		{Key: "status", Value: status},
	}
}

func statusFromErr(err error) string {
	if err != nil && !errors.Is(err, redis.Nil) {
		return "error"
	}

	return "ok"
}
