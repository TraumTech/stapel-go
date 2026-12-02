package observabilityhttp

import (
	"net/http"
	"strconv"
	"time"

	"github.com/TraumTech/stapel-go/observability"
)

var defaultBuckets = []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

// MetricsMiddleware предоставляет HTTP middleware для сбора метрик запросов.
type MetricsMiddleware struct {
	serverRequests observability.Counter
	serverDuration observability.Histogram
}

// NewMetricsMiddleware создаёт metrics middleware и регистрирует серверные метрики.
func NewMetricsMiddleware(metrics observability.Metrics) *MetricsMiddleware {
	labels := observability.WithLabels("method", "path", "status_code")
	return &MetricsMiddleware{
		serverRequests: metrics.Counter("http_server_requests_total",
			observability.WithHelp("Общее количество HTTP серверных запросов"),
			labels,
		),
		serverDuration: metrics.Histogram("http_server_request_duration_seconds",
			observability.WithHelp("Длительность обработки HTTP серверных запросов в секундах"),
			labels,
			observability.WithBuckets(defaultBuckets),
		),
	}
}

// Handler возвращает http.Handler, записывающий метрики запросов.
func (m *MetricsMiddleware) Handler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		ww := newWrappedResponseWriter(w)

		next.ServeHTTP(ww, r)

		attrs := requestAttrs(r.Method, requestRoute(r), ww.statusCode)
		m.serverRequests.Inc(r.Context(), attrs...)
		m.serverDuration.Observe(r.Context(), time.Since(start).Seconds(), attrs...)
	})
}

func requestAttrs(method, path string, statusCode int) []observability.KeyValue {
	return []observability.KeyValue{
		{Key: "method", Value: method},
		{Key: "path", Value: path},
		{Key: "status_code", Value: strconv.Itoa(statusCode)},
	}
}
