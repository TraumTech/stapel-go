package observability

import (
	"context"
	"slices"
)

// enrichedMetrics оборачивает Metrics и добавляет фиксированные лейблы
// (service, environment и т.п.) ко всем регистрируемым метрикам и ко всем
// последующим вызовам Inc/Set/Add/Observe.
//
// Лейблы прокидываются как обычные variable-labels — это значит, что
// в Prometheus каждая серия будет иметь их в наборе меток, по ним можно
// фильтровать в дашбордах/алертах и они совместимы с любым бэкендом,
// реализующим observability.Metrics (Prometheus, OTel, mock и т.д.).
type enrichedMetrics struct {
	Metrics
	attrs []KeyValue
}

func (m *enrichedMetrics) Counter(name string, opts ...MetricOption) Counter {
	opts, attrs := m.applyEnrichment(opts)
	return &enrichedCounter{Counter: m.Metrics.Counter(name, opts...), attrs: attrs}
}

func (m *enrichedMetrics) Gauge(name string, opts ...MetricOption) Gauge {
	opts, attrs := m.applyEnrichment(opts)
	return &enrichedGauge{Gauge: m.Metrics.Gauge(name, opts...), attrs: attrs}
}

func (m *enrichedMetrics) Histogram(name string, opts ...MetricOption) Histogram {
	opts, attrs := m.applyEnrichment(opts)
	return &enrichedHistogram{Histogram: m.Metrics.Histogram(name, opts...), attrs: attrs}
}

// applyEnrichment добавляет имена enriched-лейблов в конфиг метрики и
// возвращает соответствующий список KeyValue для подмешивания в emit-вызовы.
func (m *enrichedMetrics) applyEnrichment(opts []MetricOption) ([]MetricOption, []KeyValue) {
	cfg := MetricConfig{}
	for _, opt := range opts {
		opt(&cfg)
	}

	names := make([]string, 0, len(m.attrs)+len(cfg.Labels))
	for _, kv := range m.attrs {
		names = append(names, kv.Key)
	}
	names = append(names, cfg.Labels...)
	cfg.Labels = names

	newOpts := []MetricOption{WithHelp(cfg.Help), WithLabels(cfg.Labels...)}
	if len(cfg.Buckets) > 0 {
		newOpts = append(newOpts, WithBuckets(cfg.Buckets))
	}
	return newOpts, slices.Clone(m.attrs)
}

type enrichedCounter struct {
	Counter
	attrs []KeyValue
}

func (c *enrichedCounter) Inc(ctx context.Context, attrs ...KeyValue) {
	c.Counter.Inc(ctx, append(slices.Clone(c.attrs), attrs...)...)
}

func (c *enrichedCounter) Add(ctx context.Context, value float64, attrs ...KeyValue) {
	c.Counter.Add(ctx, value, append(slices.Clone(c.attrs), attrs...)...)
}

type enrichedGauge struct {
	Gauge
	attrs []KeyValue
}

func (g *enrichedGauge) Set(ctx context.Context, value float64, attrs ...KeyValue) {
	g.Gauge.Set(ctx, value, append(slices.Clone(g.attrs), attrs...)...)
}

func (g *enrichedGauge) Add(ctx context.Context, value float64, attrs ...KeyValue) {
	g.Gauge.Add(ctx, value, append(slices.Clone(g.attrs), attrs...)...)
}

type enrichedHistogram struct {
	Histogram
	attrs []KeyValue
}

func (h *enrichedHistogram) Observe(ctx context.Context, value float64, attrs ...KeyValue) {
	h.Histogram.Observe(ctx, value, append(slices.Clone(h.attrs), attrs...)...)
}

// withMetricsFields оборачивает Metrics, добавляя фиксированный набор
// лейблов ко всем регистрируемым метрикам и вызовам.
// Повторное оборачивание сплющивается, чтобы избежать вложенных wrapper'ов.
func withMetricsFields(m Metrics, attrs []KeyValue) Metrics {
	if len(attrs) == 0 {
		return m
	}
	if em, ok := m.(*enrichedMetrics); ok {
		merged := make([]KeyValue, len(em.attrs), len(em.attrs)+len(attrs))
		copy(merged, em.attrs)
		return &enrichedMetrics{Metrics: em.Metrics, attrs: append(merged, attrs...)}
	}
	return &enrichedMetrics{Metrics: m, attrs: attrs}
}
