package observabilityhttp

import (
	"net/http"
	"strconv"
	"time"

	"github.com/TraumTech/stapel-go/observability"
)

// Transport оборачивает http.RoundTripper клиентской observability:
// трассировка, метрики и логирование.
type Transport struct {
	base           http.RoundTripper
	logger         observability.Logger
	clientRequests observability.Counter
	clientDuration observability.Histogram
	tracer         observability.Tracer
}

// NewTransport создаёт клиентский Transport с observability из Observer.
// Если base равен nil, используется http.DefaultTransport.
//
// В лейбл path метрик и имя спана идёт шаблон из WithPathLabel (если задан
// в контексте запроса), иначе путь с замаскированными ID-подобными сегментами —
// для ограничения кардинальности.
func NewTransport(obs observability.Observer, base http.RoundTripper) *Transport {
	if base == nil {
		base = http.DefaultTransport
	}
	labels := observability.WithLabels("method", "path", "status_code")
	return &Transport{
		base:   base,
		logger: obs,
		clientRequests: obs.Counter("http_client_requests_total",
			observability.WithHelp("Общее количество HTTP клиентских запросов"),
			labels,
		),
		clientDuration: obs.Histogram("http_client_request_duration_seconds",
			observability.WithHelp("Длительность HTTP клиентских запросов в секундах"),
			labels,
			observability.WithBuckets(defaultBuckets),
		),
		tracer: obs,
	}
}

// RoundTrip выполняет HTTP запрос с трассировкой, метриками и логированием.
func (t *Transport) RoundTrip(req *http.Request) (*http.Response, error) {
	req = req.Clone(req.Context())

	// В имя спана и лейблы метрик идёт шаблон из контекста (WithPathLabel)
	// либо нормализованный путь (без сырых ID); в лог-поля ниже — исходный.
	pathLabel := pathLabelFromCtx(req.Context())
	if pathLabel == "" {
		pathLabel = maskPathSegments(req.URL.Path)
	}

	ctx, span := t.tracer.Start(req.Context(), "http "+req.Method+" "+pathLabel, observability.WithSpanKind(observability.SpanKindClient))
	defer span.End()
	observability.GetPropagator().Inject(ctx, headerCarrier(req.Header))
	req = req.WithContext(ctx)

	start := time.Now()
	resp, err := t.base.RoundTrip(req)
	duration := time.Since(start)

	statusCode := 0
	if resp != nil {
		statusCode = resp.StatusCode
	}

	attrs := requestAttrs(req.Method, pathLabel, statusCode)
	t.clientRequests.Inc(ctx, attrs...)
	t.clientDuration.Observe(ctx, duration.Seconds(), attrs...)

	fields := []observability.Field{
		observability.String("http.method", req.Method),
		observability.String("http.path", req.URL.Path),
		observability.String("http.status_code", strconv.Itoa(statusCode)),
		observability.Duration("http.duration", duration),
	}

	if err != nil {
		span.RecordError(err)
		span.SetStatus(observability.SpanStatusError, err.Error())
		t.logger.Error(ctx, "http client request failed", append(fields, observability.Err(err))...)
		return resp, err
	}

	span.SetAttributes(observability.String("http.status_code", strconv.Itoa(statusCode)))
	if statusCode >= 400 {
		span.SetStatus(observability.SpanStatusError, "HTTP "+strconv.Itoa(statusCode))
	} else {
		span.SetStatus(observability.SpanStatusOK, "")
	}
	t.logger.Info(ctx, "http client request completed", fields...)

	return resp, nil
}
