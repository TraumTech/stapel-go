package observabilityprometheus

import (
	"context"
	"fmt"
	"math"
	"strings"
	"sync"

	vmmetrics "github.com/VictoriaMetrics/metrics"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/TraumTech/stapel-go/observability"
)

// vmHistogram реализует observability.Histogram в формате гистограмм
// VictoriaMetrics: бакеты с лейблом vmrange создаются автоматически по факту
// наблюдений (log-шкала, ~18 бакетов на десятичный порядок), эмитятся только
// непустые. Экспозиция — обычный текстовый формат Prometheus:
//
//	<name>_bucket{vmrange="<start>...<end>", ...} <count>
//	<name>_sum{...} <sum>
//	<name>_count{...} <count>
//
// MetricsQL histogram_quantile понимает vmrange-бакеты напрямую.
// Exemplars для vmrange-бакетов не эмитятся: формат VictoriaMetrics их не
// определяет, а хранилище их не сохраняет.
type vmHistogram struct {
	labels     []string
	bucketDesc *prometheus.Desc
	sumDesc    *prometheus.Desc
	countDesc  *prometheus.Desc

	mu     sync.RWMutex
	series map[string]*vmHistogramSeries
}

type vmHistogramSeries struct {
	labelValues []string

	mu    sync.Mutex
	hist  vmmetrics.Histogram
	sum   float64
	count uint64
}

func newVMHistogram(name, help string, labels []string) *vmHistogram {
	return &vmHistogram{
		labels:     labels,
		bucketDesc: prometheus.NewDesc(name+"_bucket", help, append([]string{"vmrange"}, labels...), nil),
		sumDesc:    prometheus.NewDesc(name+"_sum", help, labels, nil),
		countDesc:  prometheus.NewDesc(name+"_count", help, labels, nil),
		series:     make(map[string]*vmHistogramSeries),
	}
}

func (h *vmHistogram) labelNames() []string { return h.labels }

func (h *vmHistogram) Observe(_ context.Context, value float64, attrs ...observability.KeyValue) {
	// негативные значения и NaN игнорируются — та же семантика, что у
	// vmmetrics.Histogram.Update; _sum/_count остаются согласованы с бакетами
	if math.IsNaN(value) || value < 0 {
		return
	}
	s := h.seriesFor(attrs)
	s.mu.Lock()
	s.hist.Update(value)
	s.sum += value
	s.count++
	s.mu.Unlock()
}

func (h *vmHistogram) seriesFor(attrs []observability.KeyValue) *vmHistogramSeries {
	vals := labelValuesFor(h.labels, attrs)
	key := strings.Join(vals, "\xff")

	h.mu.RLock()
	s, ok := h.series[key]
	h.mu.RUnlock()
	if ok {
		return s
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	if s, ok := h.series[key]; ok {
		return s
	}
	s = &vmHistogramSeries{labelValues: vals}
	h.series[key] = s
	return s
}

// Describe и Collect реализуют prometheus.Collector.
func (h *vmHistogram) Describe(ch chan<- *prometheus.Desc) {
	ch <- h.bucketDesc
	ch <- h.sumDesc
	ch <- h.countDesc
}

func (h *vmHistogram) Collect(ch chan<- prometheus.Metric) {
	h.mu.RLock()
	series := make([]*vmHistogramSeries, 0, len(h.series))
	for _, s := range h.series {
		series = append(series, s)
	}
	h.mu.RUnlock()

	for _, s := range series {
		s.mu.Lock()
		s.hist.VisitNonZeroBuckets(func(vmrange string, count uint64) {
			ch <- prometheus.MustNewConstMetric(h.bucketDesc, prometheus.CounterValue,
				float64(count), append([]string{vmrange}, s.labelValues...)...)
		})
		sum, count := s.sum, s.count
		s.mu.Unlock()
		ch <- prometheus.MustNewConstMetric(h.sumDesc, prometheus.CounterValue, sum, s.labelValues...)
		ch <- prometheus.MustNewConstMetric(h.countDesc, prometheus.CounterValue, float64(count), s.labelValues...)
	}
}

// labelValuesFor возвращает значения лейблов в порядке names. Семантика ошибок
// повторяет prometheus.Vec.With: недостающий или лишний лейбл — паника.
func labelValuesFor(names []string, attrs []observability.KeyValue) []string {
	if len(attrs) != len(names) {
		panic(fmt.Sprintf(
			"observabilityprometheus: expected %d label(s) %v, got %d attribute(s)",
			len(names), names, len(attrs),
		))
	}
	if len(names) == 0 {
		return nil
	}
	vals := make([]string, len(names))
outer:
	for i, name := range names {
		for _, kv := range attrs {
			if kv.Key == name {
				vals[i] = kv.Value
				continue outer
			}
		}
		panic(fmt.Sprintf("observabilityprometheus: missing value for label %q", name))
	}
	return vals
}
