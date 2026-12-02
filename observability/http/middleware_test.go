package observabilityhttp

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/TraumTech/stapel-go/observability"
	"github.com/TraumTech/stapel-go/observability/apitest"
)

func newTestMiddleware() (*Middleware, *apitest.Logger, *apitest.Metrics, *apitest.Tracer) {
	logger := &apitest.Logger{}
	metrics := apitest.NewMetrics()
	tracer := &apitest.Tracer{}
	obs := observability.New("test", "test", logger, metrics, tracer)
	return NewMiddleware(obs), logger, metrics, tracer
}

// ===================== Server Handler =====================

func TestHandler_Success_200(t *testing.T) {
	mw, logger, metrics, tracer := newTestMiddleware()

	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok"))
	})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/users", nil)
	req.Pattern = "GET /api/users"

	mw.Handler(inner).ServeHTTP(rec, req)

	assert.Equal(t, http.StatusOK, rec.Code)

	// Logger: Debug (status < 500)
	require.Len(t, logger.Entries, 1)
	assert.Equal(t, "debug", logger.Entries[0].Level)
	assert.Equal(t, "http server request completed", logger.Entries[0].Msg)
	assertLogField(t, logger.Entries[0].Fields, "http.method", "GET")
	assertLogField(t, logger.Entries[0].Fields, "http.path", "/api/users")
	assertLogField(t, logger.Entries[0].Fields, "http.status_code", "200")
	assertLogFieldExists(t, logger.Entries[0].Fields, "http.duration")

	// Tracer: span OK, SpanKindServer
	require.Len(t, tracer.Spans, 1)
	span := tracer.Spans[0]
	assert.Equal(t, "http GET /api/users", span.Name)
	assert.Equal(t, observability.SpanKindServer, span.Kind)
	assert.Equal(t, observability.SpanStatusOK, span.Status)
	assert.Equal(t, "200", span.Attributes["http.status_code"])
	assert.Empty(t, span.Errors)
	assert.True(t, span.Ended)

	// Metrics: server counter + histogram
	counter := metrics.Counters["http_server_requests_total"]
	require.NotNil(t, counter)
	require.Len(t, counter.Calls, 1)
	assertAttr(t, counter.Calls[0].Attrs, "method", "GET")
	assertAttr(t, counter.Calls[0].Attrs, "path", "/api/users")
	assertAttr(t, counter.Calls[0].Attrs, "status_code", "200")

	histogram := metrics.Histograms["http_server_request_duration_seconds"]
	require.NotNil(t, histogram)
	require.Len(t, histogram.Calls, 1)

	// Client метрики не созданы (создаются в NewTransport)
	assert.Nil(t, metrics.Counters["http_client_requests_total"])
}

func TestHandler_ServerError_500(t *testing.T) {
	mw, logger, metrics, tracer := newTestMiddleware()

	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/orders", nil)

	mw.Handler(inner).ServeHTTP(rec, req)

	assert.Equal(t, http.StatusInternalServerError, rec.Code)

	// Logger: Error (status >= 500)
	require.Len(t, logger.Entries, 1)
	assert.Equal(t, "error", logger.Entries[0].Level)
	assert.Equal(t, "http server request failed", logger.Entries[0].Msg)
	assertLogField(t, logger.Entries[0].Fields, "http.status_code", "500")

	// Tracer: SpanStatusError (status >= 400)
	span := tracer.Spans[0]
	assert.Equal(t, observability.SpanStatusError, span.Status)
	assert.True(t, span.Ended)

	// Metrics
	assertAttr(t, metrics.Counters["http_server_requests_total"].Calls[0].Attrs, "status_code", "500")
}

func TestHandler_ClientError_404(t *testing.T) {
	mw, logger, _, tracer := newTestMiddleware()

	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/missing", nil)

	mw.Handler(inner).ServeHTTP(rec, req)

	// Logger: Debug (status 404 < 500)
	require.Len(t, logger.Entries, 1)
	assert.Equal(t, "debug", logger.Entries[0].Level)
	assertLogField(t, logger.Entries[0].Fields, "http.status_code", "404")

	// Tracer: SpanStatusError (status 404 >= 400)
	span := tracer.Spans[0]
	assert.Equal(t, observability.SpanStatusError, span.Status)
}

func TestHandler_DefaultStatus_200(t *testing.T) {
	mw, logger, metrics, _ := newTestMiddleware()

	// Handler не вызывает WriteHeader — по умолчанию 200
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("default"))
	})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/default", nil)

	mw.Handler(inner).ServeHTTP(rec, req)

	assertLogField(t, logger.Entries[0].Fields, "http.status_code", "200")
	assertAttr(t, metrics.Counters["http_server_requests_total"].Calls[0].Attrs, "status_code", "200")
}

func TestHandler_503_ServiceUnavailable(t *testing.T) {
	mw, logger, metrics, tracer := newTestMiddleware()

	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/data", nil)

	mw.Handler(inner).ServeHTTP(rec, req)

	// Logger: Error (503 >= 500)
	assert.Equal(t, "error", logger.Entries[0].Level)
	assertLogField(t, logger.Entries[0].Fields, "http.status_code", "503")

	// Tracer: Error (503 >= 400)
	assert.Equal(t, observability.SpanStatusError, tracer.Spans[0].Status)

	assertAttr(t, metrics.Counters["http_server_requests_total"].Calls[0].Attrs, "status_code", "503")
}

func TestHandler_301_Redirect(t *testing.T) {
	mw, logger, _, tracer := newTestMiddleware()

	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusMovedPermanently)
	})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/old-path", nil)

	mw.Handler(inner).ServeHTTP(rec, req)

	// Logger: Debug (301 < 500)
	assert.Equal(t, "debug", logger.Entries[0].Level)

	// Tracer: OK (301 < 400)
	assert.Equal(t, observability.SpanStatusOK, tracer.Spans[0].Status)
}

// ===================== Recovery =====================

func TestHandler_Panic_Recovered_500(t *testing.T) {
	mw, logger, metrics, tracer := newTestMiddleware()

	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		panic("boom")
	})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/users", nil)
	req.Pattern = "GET /api/users"

	require.NotPanics(t, func() {
		mw.Handler(inner).ServeHTTP(rec, req)
	})

	// Клиенту отдан 500.
	assert.Equal(t, http.StatusInternalServerError, rec.Code)

	// Recovery залогировал панику со стек-трейсом...
	require.Len(t, logger.Entries, 2)
	panicEntry := logger.Entries[0]
	assert.Equal(t, "error", panicEntry.Level)
	assert.Equal(t, "http handler panic recovered", panicEntry.Msg)
	assertLogField(t, panicEntry.Fields, "http.method", "GET")
	assertLogField(t, panicEntry.Fields, "http.route", "/api/users")
	assertLogField(t, panicEntry.Fields, "panic", "boom")
	assertLogFieldExists(t, panicEntry.Fields, "stack")

	// ...а logging-слой увидел 500 как обычный сбой запроса.
	assert.Equal(t, "error", logger.Entries[1].Level)
	assert.Equal(t, "http server request failed", logger.Entries[1].Msg)
	assertLogField(t, logger.Entries[1].Fields, "http.status_code", "500")

	// Tracer: спан завершён со статусом error и кодом 500.
	require.Len(t, tracer.Spans, 1)
	span := tracer.Spans[0]
	assert.Equal(t, observability.SpanStatusError, span.Status)
	assert.Equal(t, "500", span.Attributes["http.status_code"])
	assert.True(t, span.Ended)

	// Metrics: код 500 зафиксирован.
	assertAttr(t, metrics.Counters["http_server_requests_total"].Calls[0].Attrs, "status_code", "500")
	require.Len(t, metrics.Histograms["http_server_request_duration_seconds"].Calls, 1)

	// Metrics: отдельный счётчик паник с controller=http и method (route).
	panicCalls := metrics.Counters["controller_panics_recovered_total"].Calls
	require.Len(t, panicCalls, 1)
	assertAttr(t, panicCalls[0].Attrs, "controller", "http")
	assertAttr(t, panicCalls[0].Attrs, "method", "/api/users")
}

func TestHandler_Panic_AfterWrite_KeepsStatus(t *testing.T) {
	mw, logger, metrics, _ := newTestMiddleware()

	// Обработчик успел отправить 200 и часть тела, затем паникует — статус уже ушёл,
	// перезаписать на 500 нельзя, но паника всё равно перехвачена и залогирована.
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("partial"))
		panic("boom after write")
	})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/stream", nil)

	require.NotPanics(t, func() {
		mw.Handler(inner).ServeHTTP(rec, req)
	})

	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "http handler panic recovered", logger.Entries[0].Msg)
	// Метрика отражает реально отправленный клиенту статус.
	assertAttr(t, metrics.Counters["http_server_requests_total"].Calls[0].Attrs, "status_code", "200")
	// Счётчик паник инкрементируется даже если статус уже был отправлен.
	require.Len(t, metrics.Counters["controller_panics_recovered_total"].Calls, 1)
}

func TestHandler_Panic_AbortHandler_Propagates(t *testing.T) {
	mw, logger, metrics, _ := newTestMiddleware()

	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		panic(http.ErrAbortHandler)
	})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/abort", nil)

	// ErrAbortHandler не перехватывается — пробрасывается для net/http.
	assert.PanicsWithValue(t, http.ErrAbortHandler, func() {
		mw.Handler(inner).ServeHTTP(rec, req)
	})
	// Паника-abort не логируется как recovered и не попадает в счётчик паник.
	for _, e := range logger.Entries {
		assert.NotEqual(t, "http handler panic recovered", e.Msg)
	}
	assert.Empty(t, metrics.Counters["controller_panics_recovered_total"].Calls)
}

func TestHandler_Panic_Ignored_NotRecovered(t *testing.T) {
	mw, _, _, _ := newTestMiddleware()

	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		panic("health boom")
	})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/health", nil)

	// Игнорируемые пути минуют всю цепочку, включая recovery — паника проходит насквозь.
	assert.Panics(t, func() {
		mw.Handler(inner).ServeHTTP(rec, req)
	})
}

// ===================== Server route pattern (Go 1.22+ ServeMux) =====================
func TestHandler_RoutePattern_ViaServeMux(t *testing.T) {
	mw, logger, metrics, tracer := newTestMiddleware()

	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/users/{id}", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/users/42", nil)

	mw.Handler(mux).ServeHTTP(rec, req)

	require.Equal(t, http.StatusOK, rec.Code)

	// Metric: path == шаблон роута, не сырой URL.
	counter := metrics.Counters["http_server_requests_total"]
	require.NotNil(t, counter)
	require.Len(t, counter.Calls, 1)
	assertAttr(t, counter.Calls[0].Attrs, "method", "GET")
	assertAttr(t, counter.Calls[0].Attrs, "path", "/api/users/{id}")

	// Log: http.path — сырой URL, http.route — шаблон.
	require.Len(t, logger.Entries, 1)
	assertLogField(t, logger.Entries[0].Fields, "http.path", "/api/users/42")
	assertLogField(t, logger.Entries[0].Fields, "http.route", "/api/users/{id}")

	// Tracer: имя span'а по шаблону + атрибуты route/path.
	require.Len(t, tracer.Spans, 1)
	span := tracer.Spans[0]
	assert.Equal(t, "http GET /api/users/{id}", span.Name)
	assert.Equal(t, "/api/users/{id}", span.Attributes["http.route"])
	assert.Equal(t, "/api/users/42", span.Attributes["http.path"])
}

func TestHandler_RoutePattern_UnmatchedRoute(t *testing.T) {
	mw, logger, metrics, tracer := newTestMiddleware()

	mux := http.NewServeMux()
	// Зарегистрирован только этот роут — /api/missing/* в него не попадёт.
	mux.HandleFunc("GET /api/users", func(w http.ResponseWriter, r *http.Request) {})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/missing/abc", nil)

	mw.Handler(mux).ServeHTTP(rec, req)

	require.Equal(t, http.StatusNotFound, rec.Code)

	counter := metrics.Counters["http_server_requests_total"]
	require.NotNil(t, counter)
	require.Len(t, counter.Calls, 1)
	assertAttr(t, counter.Calls[0].Attrs, "path", "unmatched")
	assertAttr(t, counter.Calls[0].Attrs, "status_code", "404")

	require.Len(t, logger.Entries, 1)
	assertLogField(t, logger.Entries[0].Fields, "http.path", "/api/missing/abc")
	assertLogField(t, logger.Entries[0].Fields, "http.route", "unmatched")

	require.Len(t, tracer.Spans, 1)
	span := tracer.Spans[0]
	assert.Equal(t, "http GET unmatched", span.Name)
	assert.Equal(t, "unmatched", span.Attributes["http.route"])
	assert.Equal(t, "/api/missing/abc", span.Attributes["http.path"])
}

// ===================== Client Transport =====================

// roundTripFunc — адаптер для тестирования http.RoundTripper.
type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestTransport_Success_200(t *testing.T) {
	mw, logger, metrics, tracer := newTestMiddleware()

	base := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK}, nil
	})

	transport := mw.Transport(base)
	req := httptest.NewRequest(http.MethodGet, "http://example.com/api/data", nil)

	resp, err := transport.RoundTrip(req)

	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, resp.StatusCode)

	// Logger: Info
	require.Len(t, logger.Entries, 1)
	assert.Equal(t, "info", logger.Entries[0].Level)
	assert.Equal(t, "http client request completed", logger.Entries[0].Msg)
	assertLogField(t, logger.Entries[0].Fields, "http.method", "GET")
	assertLogField(t, logger.Entries[0].Fields, "http.path", "/api/data")
	assertLogField(t, logger.Entries[0].Fields, "http.status_code", "200")

	// Tracer: span OK, SpanKindClient
	require.Len(t, tracer.Spans, 1)
	span := tracer.Spans[0]
	assert.Equal(t, "http GET /api/data", span.Name)
	assert.Equal(t, observability.SpanKindClient, span.Kind)
	assert.Equal(t, observability.SpanStatusOK, span.Status)
	assert.Equal(t, "200", span.Attributes["http.status_code"])
	assert.True(t, span.Ended)

	// Metrics: client counter + histogram
	counter := metrics.Counters["http_client_requests_total"]
	require.NotNil(t, counter)
	require.Len(t, counter.Calls, 1)
	assertAttr(t, counter.Calls[0].Attrs, "method", "GET")
	assertAttr(t, counter.Calls[0].Attrs, "path", "/api/data")
	assertAttr(t, counter.Calls[0].Attrs, "status_code", "200")

	histogram := metrics.Histograms["http_client_request_duration_seconds"]
	require.NotNil(t, histogram)
	require.Len(t, histogram.Calls, 1)

	// Server метрики не затронуты
	assert.Empty(t, metrics.Counters["http_server_requests_total"].Calls)
}

func TestTransport_ServerError_500(t *testing.T) {
	mw, logger, metrics, tracer := newTestMiddleware()

	base := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusInternalServerError}, nil
	})

	transport := mw.Transport(base)
	req := httptest.NewRequest(http.MethodPost, "http://example.com/api/create", nil)

	resp, err := transport.RoundTrip(req)

	require.NoError(t, err)
	assert.Equal(t, http.StatusInternalServerError, resp.StatusCode)

	// Logger: Info (transport error — нет, это HTTP ответ, не transport error)
	assert.Equal(t, "info", logger.Entries[0].Level)
	assertLogField(t, logger.Entries[0].Fields, "http.status_code", "500")

	// Tracer: SpanStatusError (500 >= 400)
	span := tracer.Spans[0]
	assert.Equal(t, observability.SpanStatusError, span.Status)
	assert.Empty(t, span.Errors) // RecordError не вызывается для HTTP errors

	assertAttr(t, metrics.Counters["http_client_requests_total"].Calls[0].Attrs, "status_code", "500")
}

func TestTransport_TransportError(t *testing.T) {
	mw, logger, metrics, tracer := newTestMiddleware()

	connErr := errors.New("connection refused")
	base := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return nil, connErr
	})

	transport := mw.Transport(base)
	req := httptest.NewRequest(http.MethodGet, "http://example.com/api/data", nil)

	resp, err := transport.RoundTrip(req)

	require.ErrorIs(t, err, connErr)
	assert.Nil(t, resp)

	// Logger: Error
	require.Len(t, logger.Entries, 1)
	assert.Equal(t, "error", logger.Entries[0].Level)
	assert.Equal(t, "http client request failed", logger.Entries[0].Msg)
	assertLogField(t, logger.Entries[0].Fields, "http.status_code", "0")
	assertLogFieldExists(t, logger.Entries[0].Fields, "error")

	// Tracer: SpanStatusError + RecordError
	span := tracer.Spans[0]
	assert.Equal(t, observability.SpanStatusError, span.Status)
	require.Len(t, span.Errors, 1)
	assert.ErrorIs(t, span.Errors[0], connErr)
	assert.True(t, span.Ended)

	// Metrics: status_code=0
	assertAttr(t, metrics.Counters["http_client_requests_total"].Calls[0].Attrs, "status_code", "0")
}

func TestTransport_ClientError_404(t *testing.T) {
	mw, logger, _, tracer := newTestMiddleware()

	base := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusNotFound}, nil
	})

	transport := mw.Transport(base)
	req := httptest.NewRequest(http.MethodGet, "http://example.com/api/missing", nil)

	resp, err := transport.RoundTrip(req)

	require.NoError(t, err)
	assert.Equal(t, http.StatusNotFound, resp.StatusCode)

	// Logger: Info
	assert.Equal(t, "info", logger.Entries[0].Level)

	// Tracer: SpanStatusError (404 >= 400)
	assert.Equal(t, observability.SpanStatusError, tracer.Spans[0].Status)
}

func TestTransport_Success_301(t *testing.T) {
	mw, _, _, tracer := newTestMiddleware()

	base := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusMovedPermanently}, nil
	})

	transport := mw.Transport(base)
	req := httptest.NewRequest(http.MethodGet, "http://example.com/old", nil)

	resp, err := transport.RoundTrip(req)

	require.NoError(t, err)
	assert.Equal(t, http.StatusMovedPermanently, resp.StatusCode)

	// Tracer: OK (301 < 400)
	assert.Equal(t, observability.SpanStatusOK, tracer.Spans[0].Status)
}

// ===================== Transport request immutability =====================

func TestTransport_DoesNotMutateOriginalRequest(t *testing.T) {
	mw, _, _, _ := newTestMiddleware()

	base := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK}, nil
	})

	transport := mw.Transport(base)
	req := httptest.NewRequest(http.MethodGet, "http://example.com/api/data", nil)
	req.Header.Set("X-Custom", "value")

	originalHeaders := req.Header.Clone()

	_, err := transport.RoundTrip(req)
	require.NoError(t, err)

	// Оригинальный запрос не должен быть изменён (Transport клонирует)
	assert.Equal(t, originalHeaders, req.Header)
}

// ===================== wrappedResponseWriter =====================

func TestWrappedResponseWriter_WriteHeaderOnce(t *testing.T) {
	rec := httptest.NewRecorder()
	ww := newWrappedResponseWriter(rec)

	ww.WriteHeader(http.StatusCreated)
	ww.WriteHeader(http.StatusInternalServerError) // повторный вызов — statusCode не перезаписывается

	assert.Equal(t, http.StatusCreated, ww.statusCode)
}

func TestWrappedResponseWriter_WriteImplicitOK(t *testing.T) {
	rec := httptest.NewRecorder()
	ww := newWrappedResponseWriter(rec)

	ww.Write([]byte("data"))

	// statusCode по умолчанию 200
	assert.Equal(t, http.StatusOK, ww.statusCode)
	assert.True(t, ww.written)
}

// ===================== helpers =====================

func assertAttr(t *testing.T, attrs []observability.KeyValue, key, want string) {
	t.Helper()
	for _, a := range attrs {
		if a.Key == key {
			assert.Equal(t, want, a.Value, "attr %s", key)
			return
		}
	}
	t.Errorf("attr %s not found in %v", key, attrs)
}

func assertLogField(t *testing.T, fields []observability.Field, key string, want any) {
	t.Helper()
	for _, f := range fields {
		if f.Key() == key {
			assert.Equal(t, want, f.Value(), "field %s", key)
			return
		}
	}
	t.Errorf("field %s not found", key)
}

func assertLogFieldExists(t *testing.T, fields []observability.Field, key string) {
	t.Helper()
	for _, f := range fields {
		if f.Key() == key {
			return
		}
	}
	t.Errorf("field %s not found", key)
}

// ===================== Ignore =====================

func newTestMiddlewareOpts(opts ...Option) (*Middleware, *apitest.Logger, *apitest.Metrics, *apitest.Tracer) {
	logger := &apitest.Logger{}
	metrics := apitest.NewMetrics()
	tracer := &apitest.Tracer{}
	obs := observability.New("test", "test", logger, metrics, tracer)
	return NewMiddleware(obs, opts...), logger, metrics, tracer
}

func serve(mw *Middleware, path string) {
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, path, nil)
	mw.Handler(inner).ServeHTTP(rec, req)
}

func TestHandler_Ignore_DefaultPaths(t *testing.T) {
	for _, p := range []string{"/health", "/healthz", "/ready", "/readyz", "/live", "/livez", "/metrics"} {
		mw, logger, metrics, tracer := newTestMiddleware()
		serve(mw, p)

		assert.Empty(t, logger.Entries, "path %s should not be logged", p)
		assert.Empty(t, tracer.Spans, "path %s should not be traced", p)
		assert.Empty(t, metrics.Counters["http_server_requests_total"].Calls, "path %s should not be metered", p)
	}
}

func TestHandler_Ignore_NonIgnoredPathObserved(t *testing.T) {
	mw, logger, metrics, tracer := newTestMiddleware()
	serve(mw, "/api/users")

	assert.Len(t, logger.Entries, 1)
	assert.Len(t, tracer.Spans, 1)
	require.NotNil(t, metrics.Counters["http_server_requests_total"])
	assert.Len(t, metrics.Counters["http_server_requests_total"].Calls, 1)
}

func TestHandler_Ignore_CustomPaths_ReplacesDefaults(t *testing.T) {
	mw, logger, _, tracer := newTestMiddlewareOpts(WithIgnoredPaths("/custom"))

	// /custom теперь игнорируется
	serve(mw, "/custom")
	assert.Empty(t, logger.Entries)
	assert.Empty(t, tracer.Spans)

	// /health больше не игнорируется (дефолт заменён)
	serve(mw, "/health")
	assert.Len(t, logger.Entries, 1)
	assert.Len(t, tracer.Spans, 1)
}

func TestHandler_Ignore_Disabled(t *testing.T) {
	mw, logger, _, tracer := newTestMiddlewareOpts(WithIgnoredPaths())

	serve(mw, "/health")
	assert.Len(t, logger.Entries, 1)
	assert.Len(t, tracer.Spans, 1)
}

func TestHandler_Ignore_CustomFunc(t *testing.T) {
	mw, logger, _, tracer := newTestMiddlewareOpts(WithIgnoreFunc(func(r *http.Request) bool {
		return r.URL.Path == "/skip"
	}))

	serve(mw, "/skip")
	assert.Empty(t, logger.Entries)
	assert.Empty(t, tracer.Spans)

	serve(mw, "/health") // дефолт заменён предикатом — наблюдается
	assert.Len(t, logger.Entries, 1)
}

func TestTransport_MasksIDsInMetricsAndSpan(t *testing.T) {
	mw, logger, metrics, tracer := newTestMiddleware()

	base := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK}, nil
	})

	transport := mw.Transport(base)
	req := httptest.NewRequest(http.MethodGet,
		"http://example.com/bookings/3f2a0c9e-1b4d-4e6f-8a2b-9c0d1e2f3a4b/items/42", nil)

	_, err := transport.RoundTrip(req)
	require.NoError(t, err)

	// Метрики и спан — нормализованный путь.
	counter := metrics.Counters["http_client_requests_total"]
	require.NotNil(t, counter)
	require.Len(t, counter.Calls, 1)
	assertAttr(t, counter.Calls[0].Attrs, "path", "/bookings/:id/items/:id")

	require.Len(t, tracer.Spans, 1)
	assert.Equal(t, "http GET /bookings/:id/items/:id", tracer.Spans[0].Name)

	// Лог — исходный путь.
	require.Len(t, logger.Entries, 1)
	assertLogField(t, logger.Entries[0].Fields, "http.path",
		"/bookings/3f2a0c9e-1b4d-4e6f-8a2b-9c0d1e2f3a4b/items/42")
}

func TestTransport_WithPathLabelFromContext(t *testing.T) {
	mw, logger, metrics, tracer := newTestMiddleware()

	base := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK}, nil
	})

	transport := mw.Transport(base)
	ctx := WithPathLabel(context.Background(), "/bookings/{uuid}")
	req := httptest.NewRequest(http.MethodGet,
		"http://example.com/bookings/3f2a0c9e-1b4d-4e6f-8a2b-9c0d1e2f3a4b", nil).WithContext(ctx)

	_, err := transport.RoundTrip(req)
	require.NoError(t, err)

	// Метрики и спан — шаблон из контекста (приоритет над маскированием).
	counter := metrics.Counters["http_client_requests_total"]
	require.NotNil(t, counter)
	require.Len(t, counter.Calls, 1)
	assertAttr(t, counter.Calls[0].Attrs, "path", "/bookings/{uuid}")

	require.Len(t, tracer.Spans, 1)
	assert.Equal(t, "http GET /bookings/{uuid}", tracer.Spans[0].Name)

	// Лог — исходный путь.
	require.Len(t, logger.Entries, 1)
	assertLogField(t, logger.Entries[0].Fields, "http.path",
		"/bookings/3f2a0c9e-1b4d-4e6f-8a2b-9c0d1e2f3a4b")
}

func TestTransport_NilBaseUsesDefaultTransport(t *testing.T) {
	mw, _, _, _ := newTestMiddleware()
	require.NotPanics(t, func() {
		tr := mw.Transport(nil)
		require.NotNil(t, tr)
	})
}

type enricherTestKey struct{}

func TestHandler_AppliesContextEnrichers(t *testing.T) {
	observability.RegisterContextEnricher(func(ctx context.Context) context.Context {
		return context.WithValue(ctx, enricherTestKey{}, "enriched")
	})

	mw, _, _, _ := newTestMiddleware()

	var got any
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Context().Value(enricherTestKey{})
	})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/users", nil)
	mw.Handler(inner).ServeHTTP(rec, req)

	assert.Equal(t, "enriched", got, "контекст обработчика должен пройти через ContextEnricher'ы")
}
