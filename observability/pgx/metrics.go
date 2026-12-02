package observabilitypgx

import (
	"context"
	"time"

	"github.com/TraumTech/stapel-go/observability"
)

var defaultBuckets = []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

// metricsCollector records metrics for pgx operations.
type metricsCollector struct {
	requests observability.Counter
	duration observability.Histogram
}

func newMetricsCollector(metrics observability.Metrics) *metricsCollector {
	labels := observability.WithLabels("operation", "status")

	return &metricsCollector{
		requests: metrics.Counter("pgx_queries_total",
			observability.WithHelp("Number of pgx operations"),
			labels,
		),
		duration: metrics.Histogram("pgx_query_duration_seconds",
			observability.WithHelp("Duration of pgx operations in seconds"),
			labels,
			observability.WithBuckets(defaultBuckets),
		),
	}
}

func (m *metricsCollector) record(ctx context.Context, operation string, dur time.Duration, err error) {
	attrs := operationAttrs(operation, statusFromErr(err))

	m.requests.Inc(ctx, attrs...)
	m.duration.Observe(ctx, dur.Seconds(), attrs...)
}

func operationAttrs(operation, status string) []observability.KeyValue {
	return []observability.KeyValue{
		{Key: "operation", Value: operation},
		{Key: "status", Value: status},
	}
}

func statusFromErr(err error) string {
	if isFailure(err) {
		return "error"
	}

	return "ok"
}
