package observability

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestVersion_NeverEmpty(t *testing.T) {
	// Под `go test` модульная информация присутствует, но версия модуля
	// пустая ((devel)), поэтому ожидаем "unknown"; главное — не паника и
	// непустая строка.
	v := Version()
	assert.NotEmpty(t, v)
}

func TestSDKVersions_NoPanic(t *testing.T) {
	// Под `go test` версии модулей пустые ((devel)), поэтому набор обычно
	// пуст; главное — не паника и не nil-разыменование у вызывающего.
	for module, version := range SDKVersions() {
		assert.NotEmpty(t, module)
		assert.NotEmpty(t, version)
	}
}

// gaugeSet — один вызов Set с его значением и лейблами.
type gaugeSet struct {
	value float64
	attrs []KeyValue
}

// recordingGauge запоминает все вызовы Set для проверки лейблов.
type recordingGauge struct {
	sets []gaugeSet
}

func (g *recordingGauge) Set(_ context.Context, value float64, attrs ...KeyValue) {
	g.sets = append(g.sets, gaugeSet{value: value, attrs: attrs})
}
func (g *recordingGauge) Add(context.Context, float64, ...KeyValue) {}

// recordingMetrics отдаёт отдельный recordingGauge на каждое имя метрики.
type recordingMetrics struct {
	gauges map[string]*recordingGauge
}

func newRecordingMetrics() *recordingMetrics {
	return &recordingMetrics{gauges: make(map[string]*recordingGauge)}
}

func (m *recordingMetrics) Counter(string, ...MetricOption) Counter { return noopCounter{} }

func (m *recordingMetrics) Gauge(name string, _ ...MetricOption) Gauge {
	g, ok := m.gauges[name]
	if !ok {
		g = &recordingGauge{}
		m.gauges[name] = g
	}
	return g
}

func (m *recordingMetrics) Histogram(string, ...MetricOption) Histogram { return noopHistogram{} }

// attrMap сводит лейблы одного Set в map для удобных проверок.
func attrMap(attrs []KeyValue) map[string]string {
	out := make(map[string]string, len(attrs))
	for _, kv := range attrs {
		out[kv.Key] = kv.Value
	}
	return out
}

func TestObserver_Run_EmitsAppUpWithVersion(t *testing.T) {
	m := newRecordingMetrics()
	obs := New("svc", "env", &mockLogger{}, m, &mockTracer{})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	require.NoError(t, obs.Run(ctx))

	g := m.gauges["app_up"]
	require.NotNil(t, g)
	require.Len(t, g.sets, 1)
	assert.Equal(t, float64(1), g.sets[0].value)

	// service/environment добавляются enriched-метриками, версия — нами.
	got := attrMap(g.sets[0].attrs)
	assert.Equal(t, "svc", got["service"])
	assert.Equal(t, "env", got["environment"])
	assert.Equal(t, Version(), got["observability_version"])
}

func TestObserver_emitSDKInfo_EmitsSeriesPerModule(t *testing.T) {
	m := newRecordingMetrics()
	obs := New("svc", "env", &mockLogger{}, m, &mockTracer{}).(*observer)

	versions := map[string]string{
		"observability":       "v0.13.0",
		"stapelobservability": "v0.13.0",
		"observabilityhttp":   "v0.12.1",
	}
	obs.emitSDKInfo(context.Background(), versions)

	g := m.gauges["observability_sdk_info"]
	require.NotNil(t, g)
	require.Len(t, g.sets, len(versions))

	// Собираем module -> version из эмитнутых серий и сверяем с источником;
	// заодно проверяем, что enriched-лейблы на месте, а значение = 1.
	emitted := make(map[string]string, len(g.sets))
	for _, s := range g.sets {
		assert.Equal(t, float64(1), s.value)
		got := attrMap(s.attrs)
		assert.Equal(t, "svc", got["service"])
		assert.Equal(t, "env", got["environment"])
		emitted[got["module"]] = got["version"]
	}
	assert.Equal(t, versions, emitted)
}

func TestObserver_emitSDKInfo_EmptyVersionsEmitsNothing(t *testing.T) {
	m := newRecordingMetrics()
	obs := New("svc", "env", &mockLogger{}, m, &mockTracer{}).(*observer)

	obs.emitSDKInfo(context.Background(), nil)

	if g := m.gauges["observability_sdk_info"]; g != nil {
		assert.Empty(t, g.sets)
	}
}
