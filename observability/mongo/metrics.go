package observabilitymongo

import (
	"context"

	"go.mongodb.org/mongo-driver/event"

	"github.com/TraumTech/stapel-go/observability"
)

var defaultBuckets = []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

// metricsCollector записывает метрики MongoDB команд.
type metricsCollector struct {
	requests observability.Counter
	duration observability.Histogram
}

func newMetricsCollector(metrics observability.Metrics) *metricsCollector {
	labels := observability.WithLabels("command", "database", "status")

	return &metricsCollector{
		requests: metrics.Counter("mongodb_commands_total",
			observability.WithHelp("Number of MongoDB commands"),
			labels,
		),
		duration: metrics.Histogram("mongodb_command_duration_seconds",
			observability.WithHelp("Duration of MongoDB commands in seconds"),
			labels,
			observability.WithBuckets(defaultBuckets),
		),
	}
}

func (m *metricsCollector) succeeded(ctx context.Context, evt *event.CommandSucceededEvent, database string) {
	attrs := commandAttrs(evt.CommandName, database, "ok")

	m.requests.Inc(ctx, attrs...)
	m.duration.Observe(ctx, evt.Duration.Seconds(), attrs...)
}

func (m *metricsCollector) failed(ctx context.Context, evt *event.CommandFailedEvent, database string) {
	attrs := commandAttrs(evt.CommandName, database, "error")

	m.requests.Inc(ctx, attrs...)
	m.duration.Observe(ctx, evt.Duration.Seconds(), attrs...)
}

func commandAttrs(command, database, status string) []observability.KeyValue {
	return []observability.KeyValue{
		{Key: "command", Value: command},
		{Key: "database", Value: database},
		{Key: "status", Value: status},
	}
}
