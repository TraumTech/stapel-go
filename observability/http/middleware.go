package observabilityhttp

import (
	"net/http"

	"github.com/TraumTech/stapel-go/observability"
)

// Middleware объединяет enrich, logging, metrics, tracing и recovery middleware.
type Middleware struct {
	obs      observability.Observer
	logging  *LoggingMiddleware
	metrics  *MetricsMiddleware
	tracing  *TracingMiddleware
	recovery *RecoveryMiddleware
	ignore   func(*http.Request) bool
}

// NewMiddleware создаёт комбинированный middleware из Observer.
func NewMiddleware(obs observability.Observer, opts ...Option) *Middleware {
	cfg := newConfig(opts...)
	return &Middleware{
		obs:      obs,
		logging:  NewLoggingMiddleware(obs, opts...),
		metrics:  NewMetricsMiddleware(obs),
		tracing:  NewTracingMiddleware(obs),
		recovery: NewRecoveryMiddleware(obs),
		ignore:   cfg.ignore,
	}
}

// Handler применяет все middleware в порядке: enrich -> tracing -> logging -> metrics -> recovery.
// recovery — внутреннее звено: паника обработчика перехватывается, логируется со стек-трейсом
// и (если ответ ещё не начат) превращается в 500, после чего фиксируется в спане, логе и метрике
// как обычный сбой. Запросы, попадающие под предикат игнорирования, передаются исходному
// обработчику напрямую — без логов, метрик, трассировок и recovery.
func (m *Middleware) Handler(next http.Handler) http.Handler {
	instrumented := next
	instrumented = m.recovery.Handler(instrumented)
	instrumented = m.metrics.Handler(instrumented)
	instrumented = m.logging.Handler(instrumented)
	instrumented = m.tracing.Handler(instrumented)
	instrumented = enrichHandler(instrumented)

	if m.ignore == nil {
		return instrumented
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if m.ignore(r) {
			next.ServeHTTP(w, r)
			return
		}
		instrumented.ServeHTTP(w, r)
	})
}

// Transport оборачивает http.RoundTripper клиентской observability.
func (m *Middleware) Transport(base http.RoundTripper) http.RoundTripper {
	return NewTransport(m.obs, base)
}

// enrichHandler применяет глобальные observability.ContextEnricher'ы к контексту
// запроса (request-scoped состояние SDK-модулей, например per-request Sentry Hub).
func enrichHandler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next.ServeHTTP(w, r.WithContext(observability.EnrichRequestContext(r.Context())))
	})
}
