package observabilityriver

import (
	"context"
	"time"

	"github.com/TraumTech/stapel-go/observability"
)

var defaultBuckets = []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

// controllerName — значение лейбла controller в счётчике паник контроллеров.
// Для воркера в лейбл method кладётся kind задачи.
const controllerName = "river"

func statusFromErr(err error) string {
	if err != nil {
		return "error"
	}
	return "ok"
}

func kindQueueStatusAttrs(kind, queue, status string) []observability.KeyValue {
	return []observability.KeyValue{
		{Key: "kind", Value: kind},
		{Key: "queue", Value: queue},
		{Key: "status", Value: status},
	}
}

// insertMetrics записывает метрики вставки задач.
type insertMetrics struct {
	jobs     observability.Counter
	duration observability.Histogram
}

func newInsertMetrics(metrics observability.Metrics) *insertMetrics {
	return &insertMetrics{
		jobs: metrics.Counter("river_insert_jobs_total",
			observability.WithHelp("Number of jobs inserted into River"),
			observability.WithLabels("kind", "queue", "status"),
		),
		duration: metrics.Histogram("river_insert_duration_seconds",
			observability.WithHelp("Duration of inserting a batch of jobs into River in seconds"),
			observability.WithLabels("status"),
			observability.WithBuckets(defaultBuckets),
		),
	}
}

// kindQueue идентифицирует пару (kind, queue) для агрегации счётчика вставок.
type kindQueue struct {
	kind  string
	queue string
}

// record прибавляет к счётчику задач количество вставок по каждой паре
// (kind, queue) и фиксирует длительность всей операции вставки один раз.
func (m *insertMetrics) record(ctx context.Context, counts map[kindQueue]int, dur time.Duration, err error) {
	status := statusFromErr(err)
	for kq, n := range counts {
		m.jobs.Add(ctx, float64(n), kindQueueStatusAttrs(kq.kind, kq.queue, status)...)
	}
	m.duration.Observe(ctx, dur.Seconds(), observability.KeyValue{Key: "status", Value: status})
}

// workMetrics записывает метрики обработки задач.
type workMetrics struct {
	jobs     observability.Counter
	duration observability.Histogram
	panics   observability.Counter
}

func newWorkMetrics(metrics observability.Metrics) *workMetrics {
	labels := observability.WithLabels("kind", "queue", "status")
	return &workMetrics{
		jobs: metrics.Counter("river_work_jobs_total",
			observability.WithHelp("Number of jobs processed by River"),
			labels,
		),
		duration: metrics.Histogram("river_work_duration_seconds",
			observability.WithHelp("Duration of processing a River job in seconds"),
			labels,
			observability.WithBuckets(defaultBuckets),
		),
		panics: observability.NewControllerPanicsCounter(metrics),
	}
}

func (m *workMetrics) record(ctx context.Context, kind, queue string, dur time.Duration, err error) {
	attrs := kindQueueStatusAttrs(kind, queue, statusFromErr(err))
	m.jobs.Inc(ctx, attrs...)
	m.duration.Observe(ctx, dur.Seconds(), attrs...)
}

// recordPanic инкрементирует счётчик паник контроллеров для kind задачи.
func (m *workMetrics) recordPanic(ctx context.Context, kind string) {
	observability.RecordControllerPanic(ctx, m.panics, controllerName, kind)
}
