package stapelobservability

import (
	"context"
	"errors"
	"fmt"
	"github.com/TraumTech/stapel-go"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/TraumTech/stapel-go/observability"

	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

func freePort(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	return fmt.Sprintf("%d", port)
}

func waitForServer(t *testing.T, port string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", "127.0.0.1:"+port, 50*time.Millisecond)
		if err == nil {
			conn.Close()
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("server on port %s did not start in time", port)
}

func newTestObserver(t *testing.T, opts ...Option) (observability.Observer, string) {
	t.Helper()
	port := freePort(t)
	defaults := []Option{
		WithServiceName("test-service"),
		WithEnvironment("test"),
		WithTracer(noop.NewTracerProvider().Tracer("test")),
		WithMetricsPort(port),
		WithRegistry(prometheus.NewRegistry()),
	}
	obs, err := New(append(defaults, opts...)...)
	require.NoError(t, err)
	return obs, port
}

// --- New ---

func TestNew(t *testing.T) {
	obs, _ := newTestObserver(t)
	assert.Equal(t, "test-service", obs.ServiceName())
	assert.Equal(t, "test", obs.Environment())
}

func TestNew_WithLogLevel(t *testing.T) {
	for _, level := range []observability.Level{
		observability.LevelDebug,
		observability.LevelInfo,
		observability.LevelWarn,
		observability.LevelError,
	} {
		t.Run(fmt.Sprintf("level=%d", level), func(t *testing.T) {
			obs, _ := newTestObserver(t, WithLogLevel(level))
			require.NotNil(t, obs)
		})
	}
}

func TestNew_WithLogEncoding(t *testing.T) {
	for _, enc := range []observability.LogEncoding{
		observability.LogEncodingJSON,
		observability.LogEncodingPlain,
	} {
		t.Run(fmt.Sprintf("encoding=%d", enc), func(t *testing.T) {
			obs, _ := newTestObserver(t, WithLogEncoding(enc))
			require.NotNil(t, obs)
		})
	}
}

func TestNew_WithTraceSampleRate(t *testing.T) {
	obs, _ := newTestObserver(t, WithTraceSampleRate(0.5))
	require.NotNil(t, obs)
}

func TestNew_CreatesTracerProvider(t *testing.T) {
	t.Setenv(EnvOTLPGRPCEndpoint, "127.0.0.1:"+freePort(t))
	t.Setenv(EnvOTLPGRPCInsecure, "true")
	t.Setenv(EnvOTLPGRPCHeaders, "x-token=abc,x-env=test")

	obs, err := New(WithServiceName("test-service"), WithEnvironment("test"),
		WithMetricsPort(freePort(t)),
		WithRegistry(prometheus.NewRegistry()),
		WithTraceSampleRate(0.5),
	)
	require.NoError(t, err)
	require.NotNil(t, obs)
}

// --- Run / lifecycle ---

// runningObserverSuite поднимает один экземпляр Observer со стартовавшим
// metrics-сервером и делит его между тестами, которые просто читают /metrics.
// Тесты, которым нужен собственный жизненный цикл (shutdown, bind error, кастомный
// путь), живут как обычные функции вне suite — у каждого свой Registry через
// isolatePrometheusRegistry.
type runningObserverSuite struct {
	suite.Suite
	obs    observability.Observer
	port   string
	cancel context.CancelFunc
}

func (s *runningObserverSuite) SetupSuite() {
	s.port = freePort(s.T())
	obs, err := New(WithServiceName("test-service"), WithEnvironment("test"),
		WithTracer(noop.NewTracerProvider().Tracer("test")),
		WithMetricsPort(s.port),
		WithRegistry(prometheus.NewRegistry()),
	)
	s.Require().NoError(err)
	s.obs = obs

	ctx, cancel := context.WithCancel(context.Background())
	s.cancel = cancel
	go s.obs.Run(ctx)
	waitForServer(s.T(), s.port)
}

func (s *runningObserverSuite) TearDownSuite() {
	s.cancel()
}

func (s *runningObserverSuite) metricsBody() string {
	resp, err := http.Get("http://127.0.0.1:" + s.port + "/metrics")
	s.Require().NoError(err)
	defer resp.Body.Close()
	s.Equal(http.StatusOK, resp.StatusCode)
	body, err := io.ReadAll(resp.Body)
	s.Require().NoError(err)
	return string(body)
}

func (s *runningObserverSuite) TestMetricsEndpointResponds() {
	_ = s.metricsBody()
}

func (s *runningObserverSuite) TestAppUpMetricExposed() {
	s.Contains(s.metricsBody(), `app_up{environment="test",observability_version="unknown",service="test-service"} 1`)
}

func TestRunningObserverSuite(t *testing.T) {
	suite.Run(t, new(runningObserverSuite))
}

func TestRun_AppUpWithAppVersion(t *testing.T) {
	// Подчёркивания в версии нормализуются в точки для лейбла app_version.
	obs, port := newTestObserver(t, WithAppVersion("1_2_3"))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go obs.Run(ctx)
	waitForServer(t, port)

	resp, err := http.Get("http://127.0.0.1:" + port + "/metrics")
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	assert.Contains(t, string(body),
		`app_up{app_version="1.2.3",environment="test",observability_version="unknown",service="test-service"} 1`)
}

func TestRun_CustomMetricsPath(t *testing.T) {
	obs, port := newTestObserver(t, WithMetricsPath("/custom-metrics"))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go obs.Run(ctx)
	waitForServer(t, port)

	resp, err := http.Get("http://127.0.0.1:" + port + "/custom-metrics")
	require.NoError(t, err)
	defer resp.Body.Close()

	assert.Equal(t, http.StatusOK, resp.StatusCode)
}

func TestRun_BlocksUntilContextDone(t *testing.T) {
	obs, port := newTestObserver(t)

	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan struct{})
	go func() {
		obs.Run(ctx)
		close(done)
	}()

	waitForServer(t, port)

	select {
	case <-done:
		t.Fatal("Run returned before context was cancelled")
	case <-time.After(100 * time.Millisecond):
	}

	cancel()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after context cancellation")
	}
}

func TestRun_GracefulShutdown(t *testing.T) {
	obs, port := newTestObserver(t)

	ctx, cancel := context.WithCancel(context.Background())

	errCh := make(chan error, 1)
	go func() {
		errCh <- obs.Run(ctx)
	}()

	waitForServer(t, port)

	cancel()
	assert.NoError(t, <-errCh)

	_, err := net.DialTimeout("tcp", "127.0.0.1:"+port, 100*time.Millisecond)
	assert.Error(t, err, "metrics server should not accept connections after shutdown")
}

func TestRun_ListenAndServeError(t *testing.T) {
	port := freePort(t)

	// Занимаем порт на всех интерфейсах, чтобы ListenAndServe упал с ошибкой.
	l, err := net.Listen("tcp", ":"+port)
	require.NoError(t, err)
	defer l.Close()

	obs, err := New(WithServiceName("test-service"), WithEnvironment("test"),
		WithTracer(noop.NewTracerProvider().Tracer("test")),
		WithMetricsPort(port),
		WithRegistry(prometheus.NewRegistry()),
	)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- obs.Run(ctx)
	}()

	// Run должен завершиться с ошибкой ListenAndServe, не дожидаясь ctx.Done().
	select {
	case err := <-errCh:
		require.Error(t, err)
		assert.Contains(t, err.Error(), "bind")
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after ListenAndServe error")
	}
}

// --- env parsing ---

func TestLogLevelFromEnv(t *testing.T) {
	tests := []struct {
		env  string
		want observability.Level
	}{
		{"", observability.LevelInfo},
		{"DEBUG", observability.LevelDebug},
		{"WARN", observability.LevelWarn},
		{"ERROR", observability.LevelError},
		{"UNKNOWN", observability.LevelInfo},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprintf("env=%q", tt.env), func(t *testing.T) {
			t.Setenv(EnvLogLevel, tt.env)
			assert.Equal(t, tt.want, logLevelFromEnv())
		})
	}
}

func TestLogEncodingFromEnv(t *testing.T) {
	tests := []struct {
		env  string
		want observability.LogEncoding
	}{
		{"", observability.LogEncodingJSON},
		{"PLAIN", observability.LogEncodingPlain},
		{"UNKNOWN", observability.LogEncodingJSON},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprintf("env=%q", tt.env), func(t *testing.T) {
			t.Setenv(EnvLogEncoding, tt.env)
			assert.Equal(t, tt.want, logEncodingFromEnv())
		})
	}
}

func TestMetricsPortFromEnv(t *testing.T) {
	t.Run("default", func(t *testing.T) {
		t.Setenv(EnvMetricsPort, "")
		assert.Equal(t, defaultMetricsPort, metricsPortFromEnv())
	})
	t.Run("custom", func(t *testing.T) {
		t.Setenv(EnvMetricsPort, "9090")
		assert.Equal(t, "9090", metricsPortFromEnv())
	})
}

func TestMetricsPathFromEnv(t *testing.T) {
	t.Run("default", func(t *testing.T) {
		t.Setenv(EnvMetricsPath, "")
		assert.Equal(t, defaultMetricsPath, metricsPathFromEnv())
	})
	t.Run("custom", func(t *testing.T) {
		t.Setenv(EnvMetricsPath, "/prom")
		assert.Equal(t, "/prom", metricsPathFromEnv())
	})
}

func TestTraceSampleRateFromEnv(t *testing.T) {
	tests := []struct {
		env  string
		want float64
	}{
		{"", defaultTraceSampleRate},
		{"0.5", 0.5},
		{"0", 0},
		{"1", 1},
		{"invalid", defaultTraceSampleRate},
		{"-0.1", defaultTraceSampleRate},
		{"1.5", defaultTraceSampleRate},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprintf("env=%q", tt.env), func(t *testing.T) {
			t.Setenv(EnvTraceSampleRate, tt.env)
			assert.InDelta(t, tt.want, traceSampleRateFromEnv(), 1e-9)
		})
	}
}

// --- tracing helpers ---

func TestParseHeaders(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		want map[string]string
	}{
		{"empty", "", map[string]string{}},
		{"single", "key=value", map[string]string{"key": "value"}},
		{"multiple", "k1=v1,k2=v2", map[string]string{"k1": "v1", "k2": "v2"}},
		{"spaces", " k1 = v1 , k2 = v2 ", map[string]string{"k1": "v1", "k2": "v2"}},
		{"no value", "key=", map[string]string{"key": ""}},
		{"no equals", "keyonly", map[string]string{}},
		{"empty key", "=value", map[string]string{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, parseHeaders(tt.raw))
		})
	}
}

func TestTraceContextExtractor_NoSpan(t *testing.T) {
	traceID, spanID := traceContextExtractor(context.Background())
	assert.Empty(t, traceID)
	assert.Empty(t, spanID)
}

func TestTraceContextExtractor_ValidSpan(t *testing.T) {
	traceID := trace.TraceID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	spanID := trace.SpanID{1, 2, 3, 4, 5, 6, 7, 8}
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: trace.FlagsSampled,
	})
	ctx := trace.ContextWithRemoteSpanContext(context.Background(), sc)

	gotTrace, gotSpan := traceContextExtractor(ctx)
	assert.Equal(t, traceID.String(), gotTrace)
	assert.Equal(t, spanID.String(), gotSpan)
}

func TestOtelPropagator_ExtractInject(t *testing.T) {
	otel.SetTextMapPropagator(otel.GetTextMapPropagator())

	p := &otelPropagator{}
	carrier := make(mapCarrier)

	ctx := context.Background()
	p.Inject(ctx, carrier)

	ctx2 := p.Extract(ctx, carrier)
	assert.NotNil(t, ctx2)
}

// --- direct unit tests for run/close_ ---

func TestRunFunc_ListenError(t *testing.T) {
	port := freePort(t)

	// Занимаем порт.
	l, err := net.Listen("tcp", "127.0.0.1:"+port)
	require.NoError(t, err)
	defer l.Close()

	srv := &http.Server{Addr: "127.0.0.1:" + port}

	fn := run(srv)
	errCh := fn(context.Background())

	select {
	case err := <-errCh:
		require.Error(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("expected error from run")
	}
}

func TestCloseFunc_ShutdownErrors(t *testing.T) {
	srv := &http.Server{}

	errTracer := errors.New("tracer shutdown error")
	errSentry := errors.New("sentry flush error")
	shutdownFunc := func(context.Context) error { return errTracer }
	sentryFlush := func(context.Context) error { return errSentry }

	fn := close_(srv, shutdownFunc, sentryFlush)
	err := fn(context.Background())

	require.Error(t, err)
	assert.ErrorIs(t, err, errTracer)
	assert.ErrorIs(t, err, errSentry)
}

// --- WithHook / WithField / WithFields ---

type hookCall struct {
	level observability.Level
	msg   string
}

type recordingHook struct {
	calls []hookCall
}

func (h *recordingHook) OnLog(_ context.Context, level observability.Level, msg string) []observability.Field {
	h.calls = append(h.calls, hookCall{level: level, msg: msg})
	return nil
}

func TestNew_WithLogHook(t *testing.T) {
	hook := &recordingHook{}
	obs, _ := newTestObserver(t, WithLogHook(hook))

	obs.Info(context.Background(), "hello")
	obs.Error(context.Background(), "fail")

	require.Len(t, hook.calls, 2)
	assert.Equal(t, observability.LevelInfo, hook.calls[0].level)
	assert.Equal(t, "hello", hook.calls[0].msg)
	assert.Equal(t, observability.LevelError, hook.calls[1].level)
	assert.Equal(t, "fail", hook.calls[1].msg)
}

func TestNew_WithHook_Multiple(t *testing.T) {
	hook1 := &recordingHook{}
	hook2 := &recordingHook{}
	obs, _ := newTestObserver(t, WithLogHook(hook1), WithLogHook(hook2))

	obs.Info(context.Background(), "msg")

	require.Len(t, hook1.calls, 1)
	require.Len(t, hook2.calls, 1)
	assert.Equal(t, "msg", hook1.calls[0].msg)
	assert.Equal(t, "msg", hook2.calls[0].msg)
}

func TestNew_WithHook_ReturnsFields(t *testing.T) {
	enrichHook := observability.LogHookFunc(func(_ context.Context, _ observability.Level, _ string) []observability.Field {
		return []observability.Field{observability.String("extra", "value")}
	})

	// Хук, который записывает вызовы, чтобы убедиться, что цепочка работает.
	recorder := &recordingHook{}

	obs, _ := newTestObserver(t, WithLogHook(enrichHook), WithLogHook(recorder))
	obs.Info(context.Background(), "test")

	require.Len(t, recorder.calls, 1)
	assert.Equal(t, "test", recorder.calls[0].msg)
}

func TestNew_WithField(t *testing.T) {
	hook := &recordingHook{}
	obs, _ := newTestObserver(t, WithField("version", "1.2.3"), WithLogHook(hook))

	obs.Info(context.Background(), "started")

	require.Len(t, hook.calls, 1)
	assert.Equal(t, "started", hook.calls[0].msg)
}

func TestNew_WithFields(t *testing.T) {
	hook := &recordingHook{}
	obs, _ := newTestObserver(t,
		WithFields(map[string]any{"dc": "msk", "pod": "pod-1"}),
		WithLogHook(hook),
	)

	obs.Warn(context.Background(), "warning")

	require.Len(t, hook.calls, 1)
	assert.Equal(t, observability.LevelWarn, hook.calls[0].level)
	assert.Equal(t, "warning", hook.calls[0].msg)
}

func TestNew_WithField_And_WithLogHook(t *testing.T) {
	hook := &recordingHook{}
	obs, _ := newTestObserver(t,
		WithField("app", "myapp"),
		WithFields(map[string]any{"region": "eu"}),
		WithLogHook(hook),
	)

	obs.Debug(context.Background(), "debug msg")
	obs.Infof(context.Background(), "formatted %s", "msg")

	require.Len(t, hook.calls, 2)
	assert.Equal(t, observability.LevelDebug, hook.calls[0].level)
	assert.Equal(t, "debug msg", hook.calls[0].msg)
	assert.Equal(t, observability.LevelInfo, hook.calls[1].level)
	assert.Equal(t, "formatted msg", hook.calls[1].msg)
}

// mapCarrier реализует observability.TextMapCarrier для тестов.
type mapCarrier map[string]string

func (c mapCarrier) Get(key string) string { return c[key] }
func (c mapCarrier) Set(key, value string) { c[key] = value }
func (c mapCarrier) Keys() []string {
	keys := make([]string, 0, len(c))
	for k := range c {
		keys = append(keys, k)
	}
	return keys
}

// TestNew_WithTracer_SetsUpPropagation проверяет, что пропагация trace context
// настраивается и при пользовательском трейсере (WithTracer), а не только при
// создании TracerProvider внутри New.
func TestNew_WithTracer_SetsUpPropagation(t *testing.T) {
	_, _ = newTestObserver(t) // newTestObserver использует WithTracer

	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{0x01},
		SpanID:     trace.SpanID{0x02},
		TraceFlags: trace.FlagsSampled,
	})
	ctx := trace.ContextWithSpanContext(context.Background(), sc)

	carrier := mapCarrier{}
	observability.GetPropagator().Inject(ctx, carrier)
	assert.NotEmpty(t, carrier["traceparent"], "глобальный Propagator должен инжектить traceparent")
}

// --- Native histograms ---

func TestNativeHistogramsFromEnv(t *testing.T) {
	t.Run("default", func(t *testing.T) {
		t.Setenv(EnvMetricsNativeHistograms, "")
		assert.False(t, nativeHistogramsFromEnv())
	})
	t.Run("enabled", func(t *testing.T) {
		t.Setenv(EnvMetricsNativeHistograms, "true")
		assert.True(t, nativeHistogramsFromEnv())
	})
}

// histogramShape собирает из реестра число классических бакетов и spans нативной
// гистограммы. Не именует типы client_model, чтобы не тянуть прямую зависимость.
func histogramShape(t *testing.T, reg *prometheus.Registry, name string) (classicBuckets, nativeSpans int) {
	t.Helper()
	families, err := reg.Gather()
	require.NoError(t, err)
	for _, f := range families {
		if f.GetName() == name {
			require.NotEmpty(t, f.GetMetric(), "no series for %q", name)
			h := f.GetMetric()[0].GetHistogram()
			return len(h.GetBucket()), len(h.GetPositiveSpan())
		}
	}
	t.Fatalf("histogram %q not found in registry", name)
	return 0, 0
}

// TestNew_NativeHistograms_DisabledByDefault проверяет, что через фасад без
// опции гистограммы эмитят только классические бакеты.
func TestNew_NativeHistograms_DisabledByDefault(t *testing.T) {
	reg := prometheus.NewRegistry()
	obs, err := New(WithServiceName("test-service"), WithEnvironment("test"),
		WithTracer(noop.NewTracerProvider().Tracer("test")),
		WithMetricsPort(freePort(t)),
		WithRegistry(reg),
	)
	require.NoError(t, err)

	obs.Histogram("classic_facade_seconds",
		observability.WithBuckets([]float64{0.1, 0.5, 1}),
	).Observe(context.Background(), 0.2)

	classic, native := histogramShape(t, reg, "classic_facade_seconds")
	assert.Positive(t, classic, "классические бакеты должны эмититься")
	assert.Zero(t, native, "нативная гистограмма выключена по умолчанию")
}

// TestNew_WithNativeHistograms проверяет, что WithNativeHistograms включает
// dual-emission через фасад: и классические бакеты, и нативная гистограмма.
func TestNew_WithNativeHistograms(t *testing.T) {
	reg := prometheus.NewRegistry()
	obs, err := New(WithServiceName("test-service"), WithEnvironment("test"),
		WithTracer(noop.NewTracerProvider().Tracer("test")),
		WithMetricsPort(freePort(t)),
		WithRegistry(reg),
		WithNativeHistograms(true),
	)
	require.NoError(t, err)

	obs.Histogram("native_facade_seconds",
		observability.WithBuckets([]float64{0.1, 0.5, 1}),
	).Observe(context.Background(), 0.2)

	classic, native := histogramShape(t, reg, "native_facade_seconds")
	assert.Positive(t, classic, "классические бакеты сохраняются (dual-emission)")
	assert.Positive(t, native, "ожидались spans нативной гистограммы")
}

// --- VM histograms ---

func TestVMHistogramsFromEnv(t *testing.T) {
	t.Run("default", func(t *testing.T) {
		t.Setenv(EnvMetricsVMHistograms, "")
		assert.False(t, vmHistogramsFromEnv())
	})
	t.Run("enabled", func(t *testing.T) {
		t.Setenv(EnvMetricsVMHistograms, "true")
		assert.True(t, vmHistogramsFromEnv())
	})
}

// vmHistogramFamilies возвращает наличие vmrange-бакетов и классической
// гистограммы для метрики name в реестре.
func vmHistogramFamilies(t *testing.T, reg *prometheus.Registry, name string) (vmBuckets, classic bool) {
	t.Helper()
	families, err := reg.Gather()
	require.NoError(t, err)
	for _, f := range families {
		switch f.GetName() {
		case name + "_bucket":
			vmBuckets = true
		case name:
			classic = true
		}
	}
	return vmBuckets, classic
}

// TestNew_WithVMHistograms проверяет, что WithVMHistograms переводит гистограммы
// фасада в формат VictoriaMetrics: vmrange-бакеты вместо классической гистограммы.
func TestNew_WithVMHistograms(t *testing.T) {
	reg := prometheus.NewRegistry()
	obs, err := New(WithServiceName("test-service"), WithEnvironment("test"),
		WithTracer(noop.NewTracerProvider().Tracer("test")),
		WithMetricsPort(freePort(t)),
		WithRegistry(reg),
		WithVMHistograms(true),
	)
	require.NoError(t, err)

	obs.Histogram("vm_facade_seconds").Observe(context.Background(), 0.2)

	vmBuckets, classic := vmHistogramFamilies(t, reg, "vm_facade_seconds")
	assert.True(t, vmBuckets, "ожидались vmrange-бакеты")
	assert.False(t, classic, "классической гистограммы быть не должно")
}

// TestNew_VMHistograms_FromEnv проверяет включение через переменную окружения.
func TestNew_VMHistograms_FromEnv(t *testing.T) {
	t.Setenv(EnvMetricsVMHistograms, "true")
	reg := prometheus.NewRegistry()
	obs, err := New(WithServiceName("test-service"), WithEnvironment("test"),
		WithTracer(noop.NewTracerProvider().Tracer("test")),
		WithMetricsPort(freePort(t)),
		WithRegistry(reg),
	)
	require.NoError(t, err)

	obs.Histogram("vm_env_seconds").Observe(context.Background(), 0.2)

	vmBuckets, _ := vmHistogramFamilies(t, reg, "vm_env_seconds")
	assert.True(t, vmBuckets, "ожидались vmrange-бакеты по env-переменной")
}

// --- Имя сервиса и окружение ---

func identityOptions(t *testing.T) []Option {
	t.Helper()
	return []Option{
		WithTracer(noop.NewTracerProvider().Tracer("test")),
		WithMetricsPort(freePort(t)),
		WithRegistry(prometheus.NewRegistry()),
	}
}

func TestNew_IdentityFromPlatformVariables(t *testing.T) {
	t.Setenv(stapel.EnvService, "my-api")
	t.Setenv(stapel.EnvEnvironment, "prod")

	obs, err := New(identityOptions(t)...)

	require.NoError(t, err)
	require.Equal(t, "my-api", obs.ServiceName())
	require.Equal(t, "prod", obs.Environment())
}

func TestNew_OptionsWinOverPlatformVariables(t *testing.T) {
	t.Setenv(stapel.EnvService, "my-api")
	t.Setenv(stapel.EnvEnvironment, "prod")

	obs, err := New(append(identityOptions(t), WithServiceName("other"), WithEnvironment("stage"))...)

	require.NoError(t, err)
	require.Equal(t, "other", obs.ServiceName())
	require.Equal(t, "stage", obs.Environment())
}

func TestNew_WithoutServiceName(t *testing.T) {
	_, err := New(identityOptions(t)...)

	require.ErrorIs(t, err, ErrServiceNameRequired)
}

func TestNew_EnvironmentDefaultsToLocal(t *testing.T) {
	obs, err := New(append(identityOptions(t), WithServiceName("my-api"))...)

	require.NoError(t, err)
	require.Equal(t, "local", obs.Environment())
}
