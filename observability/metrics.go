package observability

import "context"

// Metrics предоставляет фабрику для создания метрик.
type Metrics interface {
	Counter(name string, opts ...MetricOption) Counter
	Gauge(name string, opts ...MetricOption) Gauge
	Histogram(name string, opts ...MetricOption) Histogram
}

// MetricOption конфигурирует метрику.
type MetricOption func(*MetricConfig)

// MetricConfig содержит конфигурацию метрики.
type MetricConfig struct {
	Help    string
	Labels  []string
	Buckets []float64
}

func WithHelp(help string) MetricOption {
	return func(c *MetricConfig) {
		c.Help = help
	}
}

func WithLabels(names ...string) MetricOption {
	return func(c *MetricConfig) {
		c.Labels = names
	}
}

func WithBuckets(buckets []float64) MetricOption {
	return func(c *MetricConfig) {
		c.Buckets = buckets
	}
}

// KeyValue представляет пару ключ-значение для атрибутов метрик.
type KeyValue struct {
	Key   string
	Value string
}

// Counter — монотонно возрастающая метрика.
type Counter interface {
	Inc(ctx context.Context, attrs ...KeyValue)
	Add(ctx context.Context, value float64, attrs ...KeyValue)
}

// Gauge — метрика, которая может увеличиваться и уменьшаться.
type Gauge interface {
	Set(ctx context.Context, value float64, attrs ...KeyValue)
	Add(ctx context.Context, value float64, attrs ...KeyValue)
}

// Histogram записывает наблюдения в настраиваемые бакеты.
type Histogram interface {
	Observe(ctx context.Context, value float64, attrs ...KeyValue)
}
