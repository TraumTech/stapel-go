package observability

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// --- Тестовые моки (свои, потому что apitest зависит от observability и
//     отсюда импортировать его нельзя — import cycle). ---

type recCall struct {
	value float64
	attrs []KeyValue
}

type recCounter struct {
	mu    sync.Mutex
	calls []recCall
}

func (c *recCounter) Inc(_ context.Context, attrs ...KeyValue) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, recCall{value: 1, attrs: attrs})
}

func (c *recCounter) Add(_ context.Context, value float64, attrs ...KeyValue) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, recCall{value: value, attrs: attrs})
}

type recGauge struct {
	mu    sync.Mutex
	calls []recCall
}

func (g *recGauge) Set(_ context.Context, value float64, attrs ...KeyValue) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.calls = append(g.calls, recCall{value: value, attrs: attrs})
}

func (g *recGauge) Add(_ context.Context, value float64, attrs ...KeyValue) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.calls = append(g.calls, recCall{value: value, attrs: attrs})
}

type recHistogram struct {
	mu    sync.Mutex
	calls []recCall
}

func (h *recHistogram) Observe(_ context.Context, value float64, attrs ...KeyValue) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.calls = append(h.calls, recCall{value: value, attrs: attrs})
}

type recRegistration struct {
	kind string
	name string
	cfg  MetricConfig
}

// recMetrics — мок Metrics, который запоминает имена лейблов из MetricOption
// и шарит созданные counter/gauge/histogram для последующей интроспекции.
type recMetrics struct {
	mu            sync.Mutex
	registrations []recRegistration
	counters      map[string]*recCounter
	gauges        map[string]*recGauge
	histograms    map[string]*recHistogram
}

func newRecMetrics() *recMetrics {
	return &recMetrics{
		counters:   make(map[string]*recCounter),
		gauges:     make(map[string]*recGauge),
		histograms: make(map[string]*recHistogram),
	}
}

func (r *recMetrics) record(kind, name string, opts []MetricOption) {
	cfg := MetricConfig{}
	for _, opt := range opts {
		opt(&cfg)
	}
	r.mu.Lock()
	r.registrations = append(r.registrations, recRegistration{kind: kind, name: name, cfg: cfg})
	r.mu.Unlock()
}

func (r *recMetrics) Counter(name string, opts ...MetricOption) Counter {
	r.record("counter", name, opts)
	r.mu.Lock()
	defer r.mu.Unlock()
	if c, ok := r.counters[name]; ok {
		return c
	}
	c := &recCounter{}
	r.counters[name] = c
	return c
}

func (r *recMetrics) Gauge(name string, opts ...MetricOption) Gauge {
	r.record("gauge", name, opts)
	r.mu.Lock()
	defer r.mu.Unlock()
	if g, ok := r.gauges[name]; ok {
		return g
	}
	g := &recGauge{}
	r.gauges[name] = g
	return g
}

func (r *recMetrics) Histogram(name string, opts ...MetricOption) Histogram {
	r.record("histogram", name, opts)
	r.mu.Lock()
	defer r.mu.Unlock()
	if h, ok := r.histograms[name]; ok {
		return h
	}
	h := &recHistogram{}
	r.histograms[name] = h
	return h
}

// --- withMetricsFields: структура обёртки ---

func TestWithMetricsFields_WrapsMetrics(t *testing.T) {
	rec := newRecMetrics()

	em := withMetricsFields(rec, []KeyValue{{Key: "service", Value: "s"}, {Key: "environment", Value: "e"}})

	require.IsType(t, &enrichedMetrics{}, em)
	assert.Equal(t, Metrics(rec), em.(*enrichedMetrics).Metrics)
	assert.Equal(t, []KeyValue{{"service", "s"}, {"environment", "e"}}, em.(*enrichedMetrics).attrs)
}

func TestWithMetricsFields_EmptyAttrsReturnsOriginal(t *testing.T) {
	rec := newRecMetrics()

	em := withMetricsFields(rec, nil)

	// На пустом наборе обёртка не нужна — возвращаем исходный Metrics.
	assert.Equal(t, Metrics(rec), em)
}

func TestWithMetricsFields_FlattensNested(t *testing.T) {
	rec := newRecMetrics()

	em1 := withMetricsFields(rec, []KeyValue{{Key: "service", Value: "s"}})
	em2 := withMetricsFields(em1, []KeyValue{{Key: "environment", Value: "e"}, {Key: "region", Value: "r"}})

	// em2 не должен оборачивать em1 ещё одним слоем — атрибуты merge'аются
	// в один enrichedMetrics, указывающий на исходный rec.
	require.IsType(t, &enrichedMetrics{}, em2)
	inner := em2.(*enrichedMetrics)
	assert.Equal(t, Metrics(rec), inner.Metrics, "должен указывать на исходный Metrics, а не на промежуточный enrichedMetrics")
	assert.Equal(t, []KeyValue{
		{"service", "s"}, {"environment", "e"}, {"region", "r"},
	}, inner.attrs)
}

func TestWithMetricsFields_DoesNotMutateOriginal(t *testing.T) {
	rec := newRecMetrics()

	em1 := withMetricsFields(rec, []KeyValue{{Key: "service", Value: "s"}}).(*enrichedMetrics)
	_ = withMetricsFields(em1, []KeyValue{{Key: "environment", Value: "e"}})

	// Атрибуты em1 не должны измениться от повторного wrap'а.
	require.Len(t, em1.attrs, 1)
	assert.Equal(t, "service", em1.attrs[0].Key)
}

// --- Регистрация: лейблы прокидываются в опции без дублей ---

func TestEnrichedMetrics_AddsLabelsToRegistration(t *testing.T) {
	rec := newRecMetrics()
	em := withMetricsFields(rec, []KeyValue{{Key: "service", Value: "s"}, {Key: "environment", Value: "e"}})

	em.Counter("http_requests_total",
		WithHelp("number of requests"),
		WithLabels("method", "status_code"))

	require.Len(t, rec.registrations, 1)
	call := rec.registrations[0]
	assert.Equal(t, "counter", call.kind)
	assert.Equal(t, "http_requests_total", call.name)
	assert.Equal(t, "number of requests", call.cfg.Help)
	// enriched-лейблы стоят первыми, пользовательские — после, без дублей.
	assert.Equal(t, []string{"service", "environment", "method", "status_code"}, call.cfg.Labels)
}

func TestEnrichedMetrics_NoDuplicateLabelsOnRewrap(t *testing.T) {
	rec := newRecMetrics()

	em1 := withMetricsFields(rec, []KeyValue{{Key: "service", Value: "s"}})
	em2 := withMetricsFields(em1, []KeyValue{{Key: "environment", Value: "e"}})

	em2.Counter("foo", WithLabels("custom"))

	require.Len(t, rec.registrations, 1)
	// Каждый enriched-лейбл попадает в registration ровно один раз
	// (без удвоения из-за двойной обёртки).
	assert.Equal(t, []string{"service", "environment", "custom"}, rec.registrations[0].cfg.Labels)
}

func TestEnrichedMetrics_HistogramBucketsPreserved(t *testing.T) {
	rec := newRecMetrics()
	em := withMetricsFields(rec, []KeyValue{{Key: "service", Value: "s"}})

	em.Histogram("http_duration", WithBuckets([]float64{0.1, 0.5, 1}))

	require.Len(t, rec.registrations, 1)
	assert.Equal(t, []float64{0.1, 0.5, 1}, rec.registrations[0].cfg.Buckets)
	assert.Equal(t, []string{"service"}, rec.registrations[0].cfg.Labels)
}

// --- Emit: prepend на каждом вызове, без накопления между вызовами ---

func TestEnrichedCounter_PrependsAttrsOnEachCall(t *testing.T) {
	rec := newRecMetrics()
	em := withMetricsFields(rec, []KeyValue{{Key: "service", Value: "s"}, {Key: "environment", Value: "e"}})

	c := em.Counter("foo")
	c.Inc(context.Background(), KeyValue{Key: "method", Value: "GET"})
	c.Inc(context.Background(), KeyValue{Key: "method", Value: "POST"})

	underlying := rec.counters["foo"]
	require.NotNil(t, underlying)
	require.Len(t, underlying.calls, 2)

	// Каждый вызов получает ровно prepend-attrs + свои user-attrs.
	assert.Equal(t, []KeyValue{
		{"service", "s"}, {"environment", "e"}, {"method", "GET"},
	}, underlying.calls[0].attrs)
	assert.Equal(t, []KeyValue{
		{"service", "s"}, {"environment", "e"}, {"method", "POST"},
	}, underlying.calls[1].attrs)
}

func TestEnrichedCounter_NoAccumulationAcrossCalls(t *testing.T) {
	// Регрессионный кейс: append(c.attrs, user...) без slices.Clone может
	// мутировать c.attrs in-place, если у слайса есть capacity. Проверяем,
	// что user-attrs из первого вызова не "прилипают" к c.attrs.
	rec := newRecMetrics()
	em := withMetricsFields(rec, []KeyValue{{Key: "service", Value: "s"}})

	c := em.Counter("foo")
	c.Inc(context.Background(), KeyValue{Key: "user", Value: "x"})
	c.Inc(context.Background()) // без user-attrs

	calls := rec.counters["foo"].calls
	require.Len(t, calls, 2)
	assert.Equal(t, []KeyValue{{"service", "s"}, {"user", "x"}}, calls[0].attrs)
	assert.Equal(t, []KeyValue{{"service", "s"}}, calls[1].attrs,
		"prepend-attrs не должны накапливаться между вызовами Inc")
}

func TestEnrichedGauge_PrependsAttrs(t *testing.T) {
	rec := newRecMetrics()
	em := withMetricsFields(rec, []KeyValue{{Key: "service", Value: "s"}})

	g := em.Gauge("foo")
	g.Set(context.Background(), 42, KeyValue{Key: "shard", Value: "1"})
	g.Add(context.Background(), -1)

	calls := rec.gauges["foo"].calls
	require.Len(t, calls, 2)
	assert.Equal(t, []KeyValue{{"service", "s"}, {"shard", "1"}}, calls[0].attrs)
	assert.Equal(t, float64(42), calls[0].value)
	assert.Equal(t, []KeyValue{{"service", "s"}}, calls[1].attrs)
	assert.Equal(t, float64(-1), calls[1].value)
}

func TestEnrichedHistogram_PrependsAttrs(t *testing.T) {
	rec := newRecMetrics()
	em := withMetricsFields(rec, []KeyValue{{Key: "service", Value: "s"}})

	h := em.Histogram("foo")
	h.Observe(context.Background(), 0.123, KeyValue{Key: "route", Value: "/x"})

	calls := rec.histograms["foo"].calls
	require.Len(t, calls, 1)
	assert.Equal(t, []KeyValue{{"service", "s"}, {"route", "/x"}}, calls[0].attrs)
	assert.Equal(t, 0.123, calls[0].value)
}
