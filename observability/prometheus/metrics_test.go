package observabilityprometheus

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/TraumTech/stapel-go/observability"
)

func newTestMetrics() (*Metrics, *prometheus.Registry) {
	reg := prometheus.NewRegistry()
	return New(reg), reg
}

func newTestMetricsWithExemplars() (*Metrics, *prometheus.Registry) {
	reg := prometheus.NewRegistry()
	extractor := func(ctx context.Context) (string, string) {
		traceID, _ := ctx.Value(ctxTraceIDKey).(string)
		spanID, _ := ctx.Value(ctxSpanIDKey).(string)
		return traceID, spanID
	}
	return New(reg, WithTraceContextExtractor(extractor)), reg
}

type ctxKey string

const (
	ctxTraceIDKey ctxKey = "trace_id"
	ctxSpanIDKey  ctxKey = "span_id"
)

// --- Counter ---

func TestCounter_Inc(t *testing.T) {
	m, reg := newTestMetrics()
	c := m.Counter("test_counter_total",
		observability.WithHelp("test counter"),
		observability.WithLabels("method"),
	)

	ctx := context.Background()
	c.Inc(ctx, observability.KeyValue{Key: "method", Value: "GET"})
	c.Inc(ctx, observability.KeyValue{Key: "method", Value: "GET"})
	c.Inc(ctx, observability.KeyValue{Key: "method", Value: "POST"})

	expected := `
		# HELP test_counter_total test counter
		# TYPE test_counter_total counter
		test_counter_total{method="GET"} 2
		test_counter_total{method="POST"} 1
	`
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(expected), "test_counter_total"))
}

func TestCounter_Add(t *testing.T) {
	m, reg := newTestMetrics()
	c := m.Counter("test_counter_add",
		observability.WithLabels("status"),
	)

	ctx := context.Background()
	c.Add(ctx, 5, observability.KeyValue{Key: "status", Value: "ok"})
	c.Add(ctx, 3, observability.KeyValue{Key: "status", Value: "ok"})

	expected := `
		# HELP test_counter_add
		# TYPE test_counter_add counter
		test_counter_add{status="ok"} 8
	`
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(expected), "test_counter_add"))
}

func TestCounter_NoLabels(t *testing.T) {
	m, _ := newTestMetrics()
	c := m.Counter("test_counter_nolabels")

	ctx := context.Background()
	c.Inc(ctx)
	c.Inc(ctx)

	vec := c.(*counter).vec
	assert.InDelta(t, 2.0, testutil.ToFloat64(vec.With(nil)), 0.001)
}

// --- Gauge ---

func TestGauge_Set(t *testing.T) {
	m, reg := newTestMetrics()
	g := m.Gauge("test_gauge",
		observability.WithHelp("test gauge"),
		observability.WithLabels("host"),
	)

	ctx := context.Background()
	g.Set(ctx, 42, observability.KeyValue{Key: "host", Value: "a"})
	g.Set(ctx, 10, observability.KeyValue{Key: "host", Value: "a"})

	expected := `
		# HELP test_gauge test gauge
		# TYPE test_gauge gauge
		test_gauge{host="a"} 10
	`
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(expected), "test_gauge"))
}

func TestGauge_Add(t *testing.T) {
	m, reg := newTestMetrics()
	g := m.Gauge("test_gauge_add",
		observability.WithLabels("host"),
	)

	ctx := context.Background()
	g.Add(ctx, 5, observability.KeyValue{Key: "host", Value: "a"})
	g.Add(ctx, -2, observability.KeyValue{Key: "host", Value: "a"})

	expected := `
		# HELP test_gauge_add
		# TYPE test_gauge_add gauge
		test_gauge_add{host="a"} 3
	`
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(expected), "test_gauge_add"))
}

func TestGauge_NoLabels(t *testing.T) {
	m, _ := newTestMetrics()
	g := m.Gauge("test_gauge_nolabels")

	ctx := context.Background()
	g.Set(ctx, 99)

	vec := g.(*gauge).vec
	assert.InDelta(t, 99.0, testutil.ToFloat64(vec.With(nil)), 0.001)
}

// --- Histogram ---

func TestHistogram_Observe(t *testing.T) {
	m, reg := newTestMetrics()
	h := m.Histogram("test_histogram",
		observability.WithHelp("test histogram"),
		observability.WithLabels("op"),
		observability.WithBuckets([]float64{0.01, 0.05, 0.1, 0.5, 1}),
	)

	ctx := context.Background()
	h.Observe(ctx, 0.03, observability.KeyValue{Key: "op", Value: "select"})
	h.Observe(ctx, 0.07, observability.KeyValue{Key: "op", Value: "select"})
	h.Observe(ctx, 0.5, observability.KeyValue{Key: "op", Value: "select"})

	expected := `
		# HELP test_histogram test histogram
		# TYPE test_histogram histogram
		test_histogram_bucket{op="select",le="0.01"} 0
		test_histogram_bucket{op="select",le="0.05"} 1
		test_histogram_bucket{op="select",le="0.1"} 2
		test_histogram_bucket{op="select",le="0.5"} 3
		test_histogram_bucket{op="select",le="1"} 3
		test_histogram_bucket{op="select",le="+Inf"} 3
		test_histogram_sum{op="select"} 0.6
		test_histogram_count{op="select"} 3
	`
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(expected), "test_histogram"))
}

func TestHistogram_DefaultBuckets(t *testing.T) {
	m, _ := newTestMetrics()
	h := m.Histogram("test_histogram_default")

	ctx := context.Background()
	h.Observe(ctx, 0.1)
	h.Observe(ctx, 0.5)

	// Default prometheus buckets are used if none specified
	vec := h.(*histogram).vec
	count := testutil.CollectAndCount(vec)
	assert.Greater(t, count, 0)
}

// --- Native histograms ---

// gatherHistogram собирает одну гистограмму из реестра.
func gatherHistogram(t *testing.T, reg *prometheus.Registry, name string) *dto.Histogram {
	t.Helper()
	families, err := reg.Gather()
	require.NoError(t, err)
	for _, f := range families {
		if f.GetName() == name {
			require.NotEmpty(t, f.GetMetric(), "no metric series for %q", name)
			return f.GetMetric()[0].GetHistogram()
		}
	}
	t.Fatalf("histogram %q not found in registry", name)
	return nil
}

// TestHistogram_NativeHistogram_DisabledByDefault проверяет, что без опции
// эмитятся только классические бакеты.
func TestHistogram_NativeHistogram_DisabledByDefault(t *testing.T) {
	m, reg := newTestMetrics()
	h := m.Histogram("classic_only",
		observability.WithBuckets([]float64{0.1, 0.5, 1}),
	)

	h.Observe(context.Background(), 0.2)

	hist := gatherHistogram(t, reg, "classic_only")
	assert.NotEmpty(t, hist.GetBucket(), "классические бакеты должны эмититься")
	assert.Empty(t, hist.GetPositiveSpan(), "нативная гистограмма должна быть выключена по умолчанию")
}

// TestHistogram_NativeHistogram_Enabled проверяет, что WithNativeHistograms
// включает dual-emission: и классические бакеты, и нативная гистограмма.
func TestHistogram_NativeHistogram_Enabled(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := New(reg, WithNativeHistograms())
	h := m.Histogram("native_enabled",
		observability.WithBuckets([]float64{0.1, 0.5, 1}),
	)

	ctx := context.Background()
	for _, v := range []float64{0.05, 0.2, 0.7, 1.5} {
		h.Observe(ctx, v)
	}

	hist := gatherHistogram(t, reg, "native_enabled")
	// Классические бакеты сохранены.
	assert.NotEmpty(t, hist.GetBucket(), "классические бакеты должны эмититься")
	// Нативная гистограмма присутствует: schema задана и есть положительные spans.
	assert.NotEmpty(t, hist.GetPositiveSpan(), "ожидались spans нативной гистограммы")
	// schema 3 соответствует фактору 1.1.
	assert.EqualValues(t, 3, hist.GetSchema())
}

// TestHistogram_NativeHistogram_CustomFactor проверяет, что фактор настраивается.
func TestHistogram_NativeHistogram_CustomFactor(t *testing.T) {
	reg := prometheus.NewRegistry()
	// Фактор 1.0905 соответствует schema 3, 1.0443 — schema 4.
	m := New(reg, WithNativeHistogramBucketFactor(1.05))
	h := m.Histogram("native_custom")

	h.Observe(context.Background(), 0.42)

	hist := gatherHistogram(t, reg, "native_custom")
	assert.NotEmpty(t, hist.GetPositiveSpan(), "ожидались spans нативной гистограммы")
	assert.EqualValues(t, 4, hist.GetSchema())
}

// --- Multiple labels ---

func TestCounter_MultipleLabels(t *testing.T) {
	m, reg := newTestMetrics()
	c := m.Counter("http_requests_total",
		observability.WithLabels("method", "path", "status"),
	)

	ctx := context.Background()
	c.Inc(ctx,
		observability.KeyValue{Key: "method", Value: "GET"},
		observability.KeyValue{Key: "path", Value: "/api"},
		observability.KeyValue{Key: "status", Value: "200"},
	)
	c.Inc(ctx,
		observability.KeyValue{Key: "method", Value: "POST"},
		observability.KeyValue{Key: "path", Value: "/api"},
		observability.KeyValue{Key: "status", Value: "201"},
	)

	expected := `
		# HELP http_requests_total
		# TYPE http_requests_total counter
		http_requests_total{method="GET",path="/api",status="200"} 1
		http_requests_total{method="POST",path="/api",status="201"} 1
	`
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(expected), "http_requests_total"))
}

// --- Options ---

func TestApplyOpts(t *testing.T) {
	cfg := applyOpts([]observability.MetricOption{
		observability.WithHelp("help"),
		observability.WithLabels("a", "b"),
		observability.WithBuckets([]float64{1, 2, 3}),
	})

	assert.Equal(t, "help", cfg.Help)
	assert.Equal(t, []string{"a", "b"}, cfg.Labels)
	assert.Equal(t, []float64{1, 2, 3}, cfg.Buckets)
}

func TestApplyOpts_Empty(t *testing.T) {
	cfg := applyOpts(nil)

	assert.Empty(t, cfg.Help)
	assert.Nil(t, cfg.Labels)
	assert.Nil(t, cfg.Buckets)
}

// --- toLabels ---

func TestToLabels(t *testing.T) {
	labels := toLabels([]observability.KeyValue{
		{Key: "method", Value: "GET"},
		{Key: "status", Value: "200"},
	})

	assert.Equal(t, prometheus.Labels{"method": "GET", "status": "200"}, labels)
}

func TestToLabels_Empty(t *testing.T) {
	labels := toLabels(nil)
	assert.Nil(t, labels)
}

// --- Exemplars ---

func traceCtx(traceID, spanID string) context.Context {
	ctx := context.Background()
	ctx = context.WithValue(ctx, ctxTraceIDKey, traceID)
	ctx = context.WithValue(ctx, ctxSpanIDKey, spanID)
	return ctx
}

func TestCounter_Exemplar_Inc(t *testing.T) {
	m, reg := newTestMetricsWithExemplars()
	c := m.Counter("exemplar_counter_total", observability.WithLabels("method"))

	ctx := traceCtx("abc123", "span456")
	c.Inc(ctx, observability.KeyValue{Key: "method", Value: "GET"})

	metrics, err := reg.Gather()
	require.NoError(t, err)
	require.Len(t, metrics, 1)

	metric := metrics[0].GetMetric()[0]
	exemplar := metric.GetCounter().GetExemplar()
	require.NotNil(t, exemplar)

	labels := map[string]string{}
	for _, lp := range exemplar.GetLabel() {
		labels[lp.GetName()] = lp.GetValue()
	}
	assert.Equal(t, "abc123", labels["trace_id"])
	assert.Equal(t, "span456", labels["span_id"])
}

func TestCounter_Exemplar_Add(t *testing.T) {
	m, reg := newTestMetricsWithExemplars()
	c := m.Counter("exemplar_counter_add", observability.WithLabels("method"))

	ctx := traceCtx("trace1", "span1")
	c.Add(ctx, 5, observability.KeyValue{Key: "method", Value: "POST"})

	metrics, err := reg.Gather()
	require.NoError(t, err)

	exemplar := metrics[0].GetMetric()[0].GetCounter().GetExemplar()
	require.NotNil(t, exemplar)

	labels := map[string]string{}
	for _, lp := range exemplar.GetLabel() {
		labels[lp.GetName()] = lp.GetValue()
	}
	assert.Equal(t, "trace1", labels["trace_id"])
	assert.Equal(t, "span1", labels["span_id"])
}

func TestHistogram_Exemplar_Observe(t *testing.T) {
	m, reg := newTestMetricsWithExemplars()
	h := m.Histogram("exemplar_histogram",
		observability.WithLabels("op"),
		observability.WithBuckets([]float64{0.1, 0.5, 1}),
	)

	ctx := traceCtx("trace2", "span2")
	h.Observe(ctx, 0.3, observability.KeyValue{Key: "op", Value: "query"})

	metrics, err := reg.Gather()
	require.NoError(t, err)
	require.Len(t, metrics, 1)

	// Exemplars are on buckets in histograms.
	buckets := metrics[0].GetMetric()[0].GetHistogram().GetBucket()
	var found bool
	for _, b := range buckets {
		if e := b.GetExemplar(); e != nil {
			labels := map[string]string{}
			for _, lp := range e.GetLabel() {
				labels[lp.GetName()] = lp.GetValue()
			}
			assert.Equal(t, "trace2", labels["trace_id"])
			assert.Equal(t, "span2", labels["span_id"])
			found = true
			break
		}
	}
	assert.True(t, found, "exemplar not found on any histogram bucket")
}

func TestCounter_NoExemplar_WithoutExtractor(t *testing.T) {
	m, reg := newTestMetrics()
	c := m.Counter("no_exemplar_counter", observability.WithLabels("method"))

	ctx := traceCtx("abc", "def")
	c.Inc(ctx, observability.KeyValue{Key: "method", Value: "GET"})

	metrics, err := reg.Gather()
	require.NoError(t, err)

	exemplar := metrics[0].GetMetric()[0].GetCounter().GetExemplar()
	assert.Nil(t, exemplar)
}

func TestCounter_NoExemplar_EmptyTraceID(t *testing.T) {
	m, reg := newTestMetricsWithExemplars()
	c := m.Counter("empty_trace_counter", observability.WithLabels("method"))

	ctx := context.Background() // no trace context
	c.Inc(ctx, observability.KeyValue{Key: "method", Value: "GET"})

	metrics, err := reg.Gather()
	require.NoError(t, err)

	exemplar := metrics[0].GetMetric()[0].GetCounter().GetExemplar()
	assert.Nil(t, exemplar)
}

func TestExemplarFromCtx(t *testing.T) {
	extractor := func(ctx context.Context) (string, string) {
		return "t1", "s1"
	}

	labels := exemplarFromCtx(context.Background(), extractor)
	assert.Equal(t, prometheus.Labels{"trace_id": "t1", "span_id": "s1"}, labels)
}

func TestExemplarFromCtx_NilExtractor(t *testing.T) {
	labels := exemplarFromCtx(context.Background(), nil)
	assert.Nil(t, labels)
}

func TestExemplarFromCtx_EmptyTraceID(t *testing.T) {
	extractor := func(ctx context.Context) (string, string) {
		return "", ""
	}

	labels := exemplarFromCtx(context.Background(), extractor)
	assert.Nil(t, labels)
}

// --- Get-or-create ---

func TestCounter_GetOrCreate_ReturnsSameInstance(t *testing.T) {
	m, reg := newTestMetrics()
	opts := []observability.MetricOption{
		observability.WithHelp("test"),
		observability.WithLabels("method"),
	}

	c1 := m.Counter("reuse_counter", opts...)
	c2 := m.Counter("reuse_counter", opts...)

	assert.Same(t, c1, c2)

	ctx := context.Background()
	c1.Inc(ctx, observability.KeyValue{Key: "method", Value: "GET"})
	c2.Inc(ctx, observability.KeyValue{Key: "method", Value: "GET"})

	expected := `
		# HELP reuse_counter test
		# TYPE reuse_counter counter
		reuse_counter{method="GET"} 2
	`
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(expected), "reuse_counter"))
}

func TestGauge_GetOrCreate_ReturnsSameInstance(t *testing.T) {
	m, _ := newTestMetrics()
	opts := []observability.MetricOption{
		observability.WithLabels("host"),
	}

	g1 := m.Gauge("reuse_gauge", opts...)
	g2 := m.Gauge("reuse_gauge", opts...)

	assert.Same(t, g1, g2)
}

func TestHistogram_GetOrCreate_ReturnsSameInstance(t *testing.T) {
	m, _ := newTestMetrics()
	opts := []observability.MetricOption{
		observability.WithLabels("op"),
		observability.WithBuckets([]float64{0.1, 0.5}),
	}

	h1 := m.Histogram("reuse_histogram", opts...)
	h2 := m.Histogram("reuse_histogram", opts...)

	assert.Same(t, h1, h2)
}

func TestCounter_GetOrCreate_PanicsOnLabelMismatch(t *testing.T) {
	m, _ := newTestMetrics()
	m.Counter("mismatch_counter", observability.WithLabels("method"))

	assert.PanicsWithValue(t,
		`observabilityprometheus: metric "mismatch_counter" already registered with labels [method], got [status]`,
		func() {
			m.Counter("mismatch_counter", observability.WithLabels("status"))
		},
	)
}

func TestGauge_GetOrCreate_PanicsOnLabelMismatch(t *testing.T) {
	m, _ := newTestMetrics()
	m.Gauge("mismatch_gauge", observability.WithLabels("host"))

	assert.PanicsWithValue(t,
		`observabilityprometheus: metric "mismatch_gauge" already registered with labels [host], got [region]`,
		func() {
			m.Gauge("mismatch_gauge", observability.WithLabels("region"))
		},
	)
}

func TestHistogram_GetOrCreate_PanicsOnLabelMismatch(t *testing.T) {
	m, _ := newTestMetrics()
	m.Histogram("mismatch_histogram", observability.WithLabels("op"))

	assert.PanicsWithValue(t,
		`observabilityprometheus: metric "mismatch_histogram" already registered with labels [op], got [method]`,
		func() {
			m.Histogram("mismatch_histogram", observability.WithLabels("method"))
		},
	)
}

func TestCounter_GetOrCreate_NoLabels(t *testing.T) {
	m, _ := newTestMetrics()
	c1 := m.Counter("nolabel_reuse")
	c2 := m.Counter("nolabel_reuse")

	assert.Same(t, c1, c2)
}

func TestCounter_GetOrCreate_PanicsNoLabelsVsLabels(t *testing.T) {
	m, _ := newTestMetrics()
	m.Counter("nolabel_vs_label")

	assert.Panics(t, func() {
		m.Counter("nolabel_vs_label", observability.WithLabels("method"))
	})
}

// TestMetrics_ConcurrentGetOrCreate проверяет, что конкурентное создание метрики
// с одним именем не приводит к панике AlreadyRegisteredError и все горутины
// получают один и тот же collector.
func TestMetrics_ConcurrentGetOrCreate(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := New(reg)

	const goroutines = 32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			m.Counter("concurrent_total", observability.WithLabels("status")).
				Inc(context.Background(), observability.KeyValue{Key: "status", Value: "ok"})
			m.Gauge("concurrent_gauge").Set(context.Background(), 1)
			m.Histogram("concurrent_seconds").Observe(context.Background(), 0.1)
		}()
	}
	close(start)
	wg.Wait()

	families, err := reg.Gather()
	require.NoError(t, err)
	byName := map[string]float64{}
	for _, f := range families {
		if f.GetName() == "concurrent_total" {
			byName[f.GetName()] = f.GetMetric()[0].GetCounter().GetValue()
		}
	}
	assert.Equal(t, float64(goroutines), byName["concurrent_total"],
		"все инкременты должны попасть в один зарегистрированный collector")
}
