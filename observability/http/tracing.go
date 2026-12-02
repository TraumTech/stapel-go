package observabilityhttp

import (
	"net/http"
	"strconv"

	"github.com/TraumTech/stapel-go/observability"
)

// TracingMiddleware предоставляет HTTP middleware для распределённой трассировки.
type TracingMiddleware struct {
	tracer observability.Tracer
}

// NewTracingMiddleware создаёт tracing middleware.
func NewTracingMiddleware(tracer observability.Tracer) *TracingMiddleware {
	return &TracingMiddleware{tracer: tracer}
}

// Handler возвращает http.Handler, создающий спаны для каждого запроса.
// Имя спана формируется как "METHOD /path". При status >= 400 устанавливается SpanStatusError.
func (m *TracingMiddleware) Handler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := observability.GetPropagator().Extract(r.Context(), headerCarrier(r.Header))
		ctx, span := m.tracer.Start(ctx, "http "+r.Method, observability.WithSpanKind(observability.SpanKindServer))
		defer span.End()

		ww := newWrappedResponseWriter(w)
		r = r.WithContext(ctx)
		next.ServeHTTP(ww, r)

		// Имя/route известны только после матча в mux, поэтому проставляем здесь.
		route := requestRoute(r)
		span.SetName("http " + r.Method + " " + route)
		span.SetAttributes(
			observability.String("http.route", route),
			observability.String("http.path", r.URL.Path),
			observability.String("http.status_code", strconv.Itoa(ww.statusCode)),
		)
		if ww.statusCode >= 400 {
			span.SetStatus(observability.SpanStatusError, "HTTP "+strconv.Itoa(ww.statusCode))
		} else {
			span.SetStatus(observability.SpanStatusOK, "")
		}
	})
}
