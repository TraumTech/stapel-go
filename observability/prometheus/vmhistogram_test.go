package observabilityprometheus

import (
	"context"
	"math"
	"regexp"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/TraumTech/stapel-go/observability"
)

func newTestVMMetrics() (*Metrics, *prometheus.Registry) {
	reg := prometheus.NewRegistry()
	return New(reg, WithVMHistograms()), reg
}

// gatherFamily возвращает family по имени или nil.
func gatherFamily(t *testing.T, reg *prometheus.Registry, name string) *dto.MetricFamily {
	t.Helper()
	families, err := reg.Gather()
	require.NoError(t, err)
	for _, f := range families {
		if f.GetName() == name {
			return f
		}
	}
	return nil
}

func labelValue(m *dto.Metric, name string) (string, bool) {
	for _, lp := range m.GetLabel() {
		if lp.GetName() == name {
			return lp.GetValue(), true
		}
	}
	return "", false
}

var vmrangeRe = regexp.MustCompile(`^[0-9.e+-]+\.\.\.[0-9.e+-]+$`)

func TestVMHistogram_Observe(t *testing.T) {
	m, reg := newTestVMMetrics()
	h := m.Histogram("vm_test_seconds",
		observability.WithHelp("vm test"),
		observability.WithLabels("method"),
	)

	ctx := context.Background()
	h.Observe(ctx, 0.2, observability.KeyValue{Key: "method", Value: "GET"})
	h.Observe(ctx, 0.2, observability.KeyValue{Key: "method", Value: "GET"})
	h.Observe(ctx, 5, observability.KeyValue{Key: "method", Value: "GET"})

	buckets := gatherFamily(t, reg, "vm_test_seconds_bucket")
	require.NotNil(t, buckets, "ожидались vmrange-бакеты")
	var total uint64
	for _, metric := range buckets.GetMetric() {
		vmrange, ok := labelValue(metric, "vmrange")
		require.True(t, ok, "у бакета должен быть лейбл vmrange")
		assert.Regexp(t, vmrangeRe, vmrange)
		method, ok := labelValue(metric, "method")
		require.True(t, ok)
		assert.Equal(t, "GET", method)
		total += uint64(metric.GetCounter().GetValue())
	}
	assert.EqualValues(t, 3, total, "сумма по бакетам равна числу наблюдений")
	// два разных значения — два непустых бакета, le-бакетов нет
	assert.Len(t, buckets.GetMetric(), 2)

	sum := gatherFamily(t, reg, "vm_test_seconds_sum")
	require.NotNil(t, sum)
	require.Len(t, sum.GetMetric(), 1)
	assert.InDelta(t, 5.4, sum.GetMetric()[0].GetCounter().GetValue(), 1e-9)

	count := gatherFamily(t, reg, "vm_test_seconds_count")
	require.NotNil(t, count)
	require.Len(t, count.GetMetric(), 1)
	assert.EqualValues(t, 3, count.GetMetric()[0].GetCounter().GetValue())

	assert.Nil(t, gatherFamily(t, reg, "vm_test_seconds"),
		"классическая гистограмма не должна эмититься")
}

func TestVMHistogram_NoLabels(t *testing.T) {
	m, reg := newTestVMMetrics()
	h := m.Histogram("vm_nolabels_seconds")

	h.Observe(context.Background(), 1.5)

	count := gatherFamily(t, reg, "vm_nolabels_seconds_count")
	require.NotNil(t, count)
	assert.EqualValues(t, 1, count.GetMetric()[0].GetCounter().GetValue())
}

func TestVMHistogram_IgnoresNegativeAndNaN(t *testing.T) {
	m, reg := newTestVMMetrics()
	h := m.Histogram("vm_ignore_seconds")

	ctx := context.Background()
	h.Observe(ctx, -1)
	h.Observe(ctx, math.NaN())
	h.Observe(ctx, 0.5)

	count := gatherFamily(t, reg, "vm_ignore_seconds_count")
	require.NotNil(t, count)
	assert.EqualValues(t, 1, count.GetMetric()[0].GetCounter().GetValue())
	sum := gatherFamily(t, reg, "vm_ignore_seconds_sum")
	assert.InDelta(t, 0.5, sum.GetMetric()[0].GetCounter().GetValue(), 1e-9)
}

func TestVMHistogram_BucketsOptionIgnored(t *testing.T) {
	m, reg := newTestVMMetrics()
	h := m.Histogram("vm_buckets_seconds",
		observability.WithBuckets([]float64{0.1, 0.5, 1}),
	)

	h.Observe(context.Background(), 0.2)

	buckets := gatherFamily(t, reg, "vm_buckets_seconds_bucket")
	require.NotNil(t, buckets)
	for _, metric := range buckets.GetMetric() {
		_, hasLE := labelValue(metric, "le")
		assert.False(t, hasLE, "le-бакетов быть не должно")
	}
}

func TestVMHistogram_GetOrCreate_ReturnsSameInstance(t *testing.T) {
	m, _ := newTestVMMetrics()
	h1 := m.Histogram("vm_same_seconds", observability.WithLabels("method"))
	h2 := m.Histogram("vm_same_seconds", observability.WithLabels("method"))
	assert.Same(t, h1.(*vmHistogram), h2.(*vmHistogram))
}

func TestVMHistogram_GetOrCreate_PanicsOnLabelMismatch(t *testing.T) {
	m, _ := newTestVMMetrics()
	m.Histogram("vm_mismatch_seconds", observability.WithLabels("method"))
	assert.Panics(t, func() {
		m.Histogram("vm_mismatch_seconds", observability.WithLabels("status"))
	})
}

func TestVMHistogram_PanicsOnMissingLabel(t *testing.T) {
	m, _ := newTestVMMetrics()
	h := m.Histogram("vm_missing_seconds", observability.WithLabels("method"))
	assert.Panics(t, func() {
		h.Observe(context.Background(), 1)
	})
	assert.Panics(t, func() {
		h.Observe(context.Background(), 1, observability.KeyValue{Key: "status", Value: "200"})
	})
}

func TestVMHistogram_CountersAndGaugesUnaffected(t *testing.T) {
	m, reg := newTestVMMetrics()
	m.Counter("vm_mode_counter_total").Inc(context.Background())

	f := gatherFamily(t, reg, "vm_mode_counter_total")
	require.NotNil(t, f)
	assert.Equal(t, dto.MetricType_COUNTER, f.GetType())
}

func TestLabelValuesFor(t *testing.T) {
	vals := labelValuesFor([]string{"a", "b"}, []observability.KeyValue{
		{Key: "b", Value: "2"},
		{Key: "a", Value: "1"},
	})
	assert.Equal(t, []string{"1", "2"}, vals)
	assert.Nil(t, labelValuesFor(nil, nil))
}
