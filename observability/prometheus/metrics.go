package observabilityprometheus

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/TraumTech/stapel-go/observability"
)

const (
	// DefaultNativeHistogramBucketFactor — коэффициент роста соседних бакетов
	// нативной гистограммы. 1.1 даёт ~10% относительную ширину бакета (schema 3)
	// — рекомендованный Prometheus баланс между точностью квантилей и числом
	// бакетов. Значение <= 1 отключает нативные гистограммы.
	DefaultNativeHistogramBucketFactor = 1.1

	// DefaultNativeHistogramMaxBucketNumber ограничивает число активных бакетов
	// на серию, чтобы наблюдения с высокой дисперсией не приводили к
	// неограниченному росту кардинальности. 0 означало бы «без лимита».
	DefaultNativeHistogramMaxBucketNumber = 160

	// DefaultNativeHistogramMinResetDuration — минимальный интервал между
	// сбросами гистограммы при достижении лимита бакетов. Защищает от слишком
	// частого огрубления разрешения.
	DefaultNativeHistogramMinResetDuration = time.Hour
)

// Option конфигурирует Metrics.
type Option func(*Metrics)

type nativeHistogramConfig struct {
	factor           float64
	maxBucketNumber  uint32
	minResetDuration time.Duration
}

// WithTraceContextExtractor включает Prometheus exemplars.
// Если задан, trace_id и span_id из контекста добавляются к Counter и Histogram.
func WithTraceContextExtractor(fn observability.TraceContextExtractor) Option {
	return func(m *Metrics) {
		m.traceExtractor = fn
	}
}

func WithNativeHistograms() Option {
	return func(m *Metrics) {
		m.nativeHistogram.factor = DefaultNativeHistogramBucketFactor
	}
}

func WithNativeHistogramBucketFactor(factor float64) Option {
	return func(m *Metrics) {
		m.nativeHistogram.factor = factor
	}
}

// WithVMHistograms переводит гистограммы в формат VictoriaMetrics: бакеты с
// лейблом vmrange создаются автоматически (WithBuckets игнорируется), эмитятся
// только непустые, экспозиция остаётся текстовой — protobuf-скрейп не нужен.
// Требует VictoriaMetrics на стороне хранилища (histogram_quantile MetricsQL
// понимает vmrange). Имеет приоритет над WithNativeHistograms; exemplars для
// гистограмм в этом режиме не эмитятся.
func WithVMHistograms() Option {
	return func(m *Metrics) {
		m.vmHistograms = true
	}
}

// Metrics реализует api.Metrics на основе Prometheus.
// Потокобезопасен: повторный вызов Counter/Gauge/Histogram с тем же именем
// возвращает ранее созданный экземпляр (get-or-create семантика).
type Metrics struct {
	registerer      prometheus.Registerer
	traceExtractor  observability.TraceContextExtractor
	nativeHistogram nativeHistogramConfig
	vmHistograms    bool
	counters        sync.Map // name → *counter
	gauges          sync.Map // name → *gauge
	histograms      sync.Map // name → *histogram
}

// New создаёт экземпляр Metrics на основе Prometheus.
func New(registerer prometheus.Registerer, opts ...Option) *Metrics {
	m := &Metrics{
		registerer: registerer,
		nativeHistogram: nativeHistogramConfig{
			maxBucketNumber:  DefaultNativeHistogramMaxBucketNumber,
			minResetDuration: DefaultNativeHistogramMinResetDuration,
		},
	}
	for _, opt := range opts {
		opt(m)
	}
	return m
}

func (m *Metrics) Counter(name string, opts ...observability.MetricOption) observability.Counter {
	if v, ok := m.counters.Load(name); ok {
		c := v.(*counter)
		mustMatchLabels(name, c.labels, applyOpts(opts).Labels)
		return c
	}
	cfg := applyOpts(opts)
	vec := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: name,
		Help: cfg.Help,
	}, cfg.Labels)
	vec = registerOrExisting(m.registerer, vec)
	c := &counter{vec: vec, labels: cfg.Labels, traceExtractor: m.traceExtractor}
	if v, loaded := m.counters.LoadOrStore(name, c); loaded {
		return v.(*counter)
	}
	return c
}

func (m *Metrics) Gauge(name string, opts ...observability.MetricOption) observability.Gauge {
	if v, ok := m.gauges.Load(name); ok {
		g := v.(*gauge)
		mustMatchLabels(name, g.labels, applyOpts(opts).Labels)
		return g
	}
	cfg := applyOpts(opts)
	vec := prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: name,
		Help: cfg.Help,
	}, cfg.Labels)
	vec = registerOrExisting(m.registerer, vec)
	g := &gauge{vec: vec, labels: cfg.Labels}
	if v, loaded := m.gauges.LoadOrStore(name, g); loaded {
		return v.(*gauge)
	}
	return g
}

// histogramMetric объединяет обе реализации гистограммы (классическую и
// VictoriaMetrics) для get-or-create с проверкой лейблов.
type histogramMetric interface {
	observability.Histogram
	labelNames() []string
}

func (m *Metrics) Histogram(name string, opts ...observability.MetricOption) observability.Histogram {
	if v, ok := m.histograms.Load(name); ok {
		h := v.(histogramMetric)
		mustMatchLabels(name, h.labelNames(), applyOpts(opts).Labels)
		return h
	}
	cfg := applyOpts(opts)
	if m.vmHistograms {
		h := registerOrExisting(m.registerer, newVMHistogram(name, cfg.Help, cfg.Labels))
		if v, loaded := m.histograms.LoadOrStore(name, h); loaded {
			return v.(histogramMetric)
		}
		return h
	}
	hOpts := prometheus.HistogramOpts{
		Name:    name,
		Help:    cfg.Help,
		Buckets: cfg.Buckets,
	}

	if m.nativeHistogram.factor > 1 {
		hOpts.NativeHistogramBucketFactor = m.nativeHistogram.factor
		hOpts.NativeHistogramMaxBucketNumber = m.nativeHistogram.maxBucketNumber
		hOpts.NativeHistogramMinResetDuration = m.nativeHistogram.minResetDuration
	}
	vec := prometheus.NewHistogramVec(hOpts, cfg.Labels)
	vec = registerOrExisting(m.registerer, vec)
	h := &histogram{vec: vec, labels: cfg.Labels, traceExtractor: m.traceExtractor}
	if v, loaded := m.histograms.LoadOrStore(name, h); loaded {
		return v.(*histogram)
	}
	return h
}

// registerOrExisting регистрирует collector в реестре. Если collector с таким
// именем уже зарегистрирован — например, конкурентным вызовом get-or-create
// между Load и LoadOrStore — возвращает существующий экземпляр. На прочие
// ошибки регистрации паникует, как MustRegister.
func registerOrExisting[C prometheus.Collector](r prometheus.Registerer, c C) C {
	err := r.Register(c)
	if err == nil {
		return c
	}
	var are prometheus.AlreadyRegisteredError
	if errors.As(err, &are) {
		if existing, ok := are.ExistingCollector.(C); ok {
			return existing
		}
	}
	panic(err)
}

func mustMatchLabels(name string, existing, requested []string) {
	if !slices.Equal(existing, requested) {
		panic(fmt.Sprintf(
			"observabilityprometheus: metric %q already registered with labels %v, got %v",
			name, existing, requested,
		))
	}
}

type counter struct {
	vec            *prometheus.CounterVec
	labels         []string
	traceExtractor observability.TraceContextExtractor
}

func (c *counter) Inc(ctx context.Context, attrs ...observability.KeyValue) {
	metric := c.vec.With(toLabels(attrs))
	if exemplar := exemplarFromCtx(ctx, c.traceExtractor); exemplar != nil {
		metric.(prometheus.ExemplarAdder).AddWithExemplar(1, exemplar)
	} else {
		metric.Inc()
	}
}

func (c *counter) Add(ctx context.Context, value float64, attrs ...observability.KeyValue) {
	metric := c.vec.With(toLabels(attrs))
	if exemplar := exemplarFromCtx(ctx, c.traceExtractor); exemplar != nil {
		metric.(prometheus.ExemplarAdder).AddWithExemplar(value, exemplar)
	} else {
		metric.Add(value)
	}
}

type gauge struct {
	vec    *prometheus.GaugeVec
	labels []string
}

func (g *gauge) Set(_ context.Context, value float64, attrs ...observability.KeyValue) {
	g.vec.With(toLabels(attrs)).Set(value)
}

func (g *gauge) Add(_ context.Context, value float64, attrs ...observability.KeyValue) {
	g.vec.With(toLabels(attrs)).Add(value)
}

type histogram struct {
	vec            *prometheus.HistogramVec
	labels         []string
	traceExtractor observability.TraceContextExtractor
}

func (h *histogram) labelNames() []string { return h.labels }

func (h *histogram) Observe(ctx context.Context, value float64, attrs ...observability.KeyValue) {
	metric := h.vec.With(toLabels(attrs))
	if exemplar := exemplarFromCtx(ctx, h.traceExtractor); exemplar != nil {
		metric.(prometheus.ExemplarObserver).ObserveWithExemplar(value, exemplar)
	} else {
		metric.Observe(value)
	}
}

func exemplarFromCtx(ctx context.Context, extractor observability.TraceContextExtractor) prometheus.Labels {
	if extractor == nil {
		return nil
	}
	traceID, spanID := extractor(ctx)
	if traceID == "" {
		return nil
	}
	return prometheus.Labels{"trace_id": traceID, "span_id": spanID}
}

func applyOpts(opts []observability.MetricOption) observability.MetricConfig {
	var cfg observability.MetricConfig
	for _, opt := range opts {
		opt(&cfg)
	}
	return cfg
}

func toLabels(attrs []observability.KeyValue) prometheus.Labels {
	if len(attrs) == 0 {
		return nil
	}
	labels := make(prometheus.Labels, len(attrs))
	for _, kv := range attrs {
		labels[kv.Key] = kv.Value
	}
	return labels
}
