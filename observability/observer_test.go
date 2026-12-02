package observability

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// --- test helpers ---

type mockTracer struct {
	spans []*mockSpan
}

func (t *mockTracer) Start(ctx context.Context, name string, _ ...SpanOption) (context.Context, Span) {
	s := &mockSpan{name: name, attrs: make(map[string]any)}
	t.spans = append(t.spans, s)
	return ctx, s
}

type mockSpan struct {
	name  string
	attrs map[string]any
}

func (s *mockSpan) End() {}
func (s *mockSpan) SetAttributes(attrs ...Field) {
	for _, f := range attrs {
		s.attrs[f.Key()] = f.Value()
	}
}
func (s *mockSpan) RecordError(error)                {}
func (s *mockSpan) SetStatus(SpanStatusCode, string) {}
func (s *mockSpan) SetName(string)                   {}

type mockMetrics struct{}

func (m *mockMetrics) Counter(string, ...MetricOption) Counter     { return noopCounter{} }
func (m *mockMetrics) Gauge(string, ...MetricOption) Gauge         { return noopGauge{} }
func (m *mockMetrics) Histogram(string, ...MetricOption) Histogram { return noopHistogram{} }

type noopCounter struct{}

func (noopCounter) Inc(context.Context, ...KeyValue)          {}
func (noopCounter) Add(context.Context, float64, ...KeyValue) {}

type noopGauge struct{}

func (noopGauge) Set(context.Context, float64, ...KeyValue) {}
func (noopGauge) Add(context.Context, float64, ...KeyValue) {}

type noopHistogram struct{}

func (noopHistogram) Observe(context.Context, float64, ...KeyValue) {}

// captureMetrics запоминает конфигурацию и значения гейджа для проверки app_up.
type captureMetrics struct {
	mockMetrics
	gaugeName   string
	gaugeLabels []string
	gauge       captureGauge
}

func (m *captureMetrics) Gauge(name string, opts ...MetricOption) Gauge {
	// Run создаёт несколько гейджей (app_up, observability_sdk_info, ...).
	// Захватываем только app_up, чтобы остальные не затирали проверяемое.
	if name != "app_up" {
		return noopGauge{}
	}
	var cfg MetricConfig
	for _, opt := range opts {
		opt(&cfg)
	}
	m.gaugeName = name
	m.gaugeLabels = cfg.Labels
	return &m.gauge
}

type captureGauge struct {
	value float64
	attrs []KeyValue
}

func (g *captureGauge) Set(_ context.Context, value float64, attrs ...KeyValue) {
	g.value = value
	g.attrs = attrs
}
func (g *captureGauge) Add(context.Context, float64, ...KeyValue) {}

func newTestObserver() (Observer, *mockLogger, *mockTracer) {
	log := &mockLogger{}
	tr := &mockTracer{}
	obs := New("test-service", "test-env", log, &mockMetrics{}, tr)
	return obs, log, tr
}

// --- New ---

func TestNew_AddsServiceAndEnvironment(t *testing.T) {
	obs, mock, _ := newTestObserver()

	obs.Info(context.Background(), "hello")

	require.Len(t, mock.entries, 1)
	fields := mock.entries[0].fields
	fieldMap := fieldsToMap(fields)
	assert.Equal(t, "test-service", fieldMap["service"])
	assert.Equal(t, "test-env", fieldMap["environment"])
}

func TestNew_ServiceNameAndEnvironment(t *testing.T) {
	obs, _, _ := newTestObserver()

	assert.Equal(t, "test-service", obs.ServiceName())
	assert.Equal(t, "test-env", obs.Environment())
}

// --- WithLogField ---

func TestObserver_WithLogField_EnrichesLogs(t *testing.T) {
	obs, mock, _ := newTestObserver()

	obs2 := obs.WithLogField("request_id", "abc")
	obs2.Info(context.Background(), "msg")

	require.Len(t, mock.entries, 1)
	fieldMap := fieldsToMap(mock.entries[0].fields)
	assert.Equal(t, "abc", fieldMap["request_id"])
}

func TestObserver_WithLogField_DoesNotEnrichTraces(t *testing.T) {
	obs, _, tr := newTestObserver()

	obs2 := obs.WithLogField("request_id", "abc")
	_, span := obs2.Start(context.Background(), "op")
	span.End()

	require.Len(t, tr.spans, 1)
	assert.Empty(t, tr.spans[0].attrs)
}

func TestObserver_WithLogFields_EnrichesLogs(t *testing.T) {
	obs, mock, _ := newTestObserver()

	obs2 := obs.WithLogFields(map[string]any{"a": "1", "b": "2"})
	obs2.Info(context.Background(), "msg")

	require.Len(t, mock.entries, 1)
	fieldMap := fieldsToMap(mock.entries[0].fields)
	assert.Equal(t, "1", fieldMap["a"])
	assert.Equal(t, "2", fieldMap["b"])
}

func TestObserver_WithLogFields_DoesNotEnrichTraces(t *testing.T) {
	obs, _, tr := newTestObserver()

	obs2 := obs.WithLogFields(map[string]any{"a": "1"})
	_, span := obs2.Start(context.Background(), "op")
	span.End()

	require.Len(t, tr.spans, 1)
	assert.Empty(t, tr.spans[0].attrs)
}

// --- WithTraceField ---

func TestObserver_WithTraceField_EnrichesTraces(t *testing.T) {
	obs, _, tr := newTestObserver()

	obs2 := obs.WithTraceField("deployment", "canary")
	_, span := obs2.Start(context.Background(), "op")
	span.End()

	require.Len(t, tr.spans, 1)
	assert.Equal(t, "canary", tr.spans[0].attrs["deployment"])
}

func TestObserver_WithTraceField_DoesNotEnrichLogs(t *testing.T) {
	obs, mock, _ := newTestObserver()

	obs2 := obs.WithTraceField("deployment", "canary")
	obs2.Info(context.Background(), "msg")

	require.Len(t, mock.entries, 1)
	fieldMap := fieldsToMap(mock.entries[0].fields)
	assert.Empty(t, fieldMap["deployment"])
}

func TestObserver_WithTraceFields_EnrichesTraces(t *testing.T) {
	obs, _, tr := newTestObserver()

	obs2 := obs.WithTraceFields(map[string]any{"a": "1", "b": "2"})
	_, span := obs2.Start(context.Background(), "op")
	span.End()

	require.Len(t, tr.spans, 1)
	assert.Equal(t, "1", tr.spans[0].attrs["a"])
	assert.Equal(t, "2", tr.spans[0].attrs["b"])
}

func TestObserver_WithTraceFields_DoesNotEnrichLogs(t *testing.T) {
	obs, mock, _ := newTestObserver()

	obs2 := obs.WithTraceFields(map[string]any{"a": "1"})
	obs2.Info(context.Background(), "msg")

	require.Len(t, mock.entries, 1)
	fieldMap := fieldsToMap(mock.entries[0].fields)
	assert.Empty(t, fieldMap["a"])
}

// --- WithField ---

func TestObserver_WithField_EnrichesBoth(t *testing.T) {
	obs, mock, tr := newTestObserver()

	obs2 := obs.WithField("version", "1.0")
	obs2.Info(context.Background(), "msg")
	_, span := obs2.Start(context.Background(), "op")
	span.End()

	// Лог содержит поле
	require.Len(t, mock.entries, 1)
	fieldMap := fieldsToMap(mock.entries[0].fields)
	assert.Equal(t, "1.0", fieldMap["version"])

	// Спан содержит атрибут
	require.Len(t, tr.spans, 1)
	assert.Equal(t, "1.0", tr.spans[0].attrs["version"])
}

func TestObserver_WithFields_EnrichesBoth(t *testing.T) {
	obs, mock, tr := newTestObserver()

	obs2 := obs.WithFields(map[string]any{"a": "1", "b": "2"})
	obs2.Info(context.Background(), "msg")
	_, span := obs2.Start(context.Background(), "op")
	span.End()

	// Лог
	require.Len(t, mock.entries, 1)
	fieldMap := fieldsToMap(mock.entries[0].fields)
	assert.Equal(t, "1", fieldMap["a"])
	assert.Equal(t, "2", fieldMap["b"])

	// Спан
	require.Len(t, tr.spans, 1)
	assert.Equal(t, "1", tr.spans[0].attrs["a"])
	assert.Equal(t, "2", tr.spans[0].attrs["b"])
}

// --- WithComponent ---

func TestObserver_WithComponent_EnrichesBoth(t *testing.T) {
	obs, mock, tr := newTestObserver()

	obs2 := obs.WithComponent("auth")
	obs2.Info(context.Background(), "msg")
	_, span := obs2.Start(context.Background(), "op")
	span.End()

	// Лог
	require.Len(t, mock.entries, 1)
	fieldMap := fieldsToMap(mock.entries[0].fields)
	assert.Equal(t, "auth", fieldMap["component"])

	// Спан
	require.Len(t, tr.spans, 1)
	assert.Equal(t, "auth", tr.spans[0].attrs["component"])
}

// --- Цепочки вызовов ---

func TestObserver_Chained_WithField_WithLogField_WithTraceField(t *testing.T) {
	obs, mock, tr := newTestObserver()

	obs2 := obs.
		WithField("version", "1.0").
		WithLogField("log_only", "yes").
		WithTraceField("trace_only", "yes")

	obs2.Info(context.Background(), "msg")
	_, span := obs2.Start(context.Background(), "op")
	span.End()

	// Лог содержит version и log_only, но не trace_only
	fieldMap := fieldsToMap(mock.entries[0].fields)
	assert.Equal(t, "1.0", fieldMap["version"])
	assert.Equal(t, "yes", fieldMap["log_only"])
	assert.Empty(t, fieldMap["trace_only"])

	// Спан содержит version и trace_only, но не log_only
	assert.Equal(t, "1.0", tr.spans[0].attrs["version"])
	assert.Equal(t, "yes", tr.spans[0].attrs["trace_only"])
	assert.Empty(t, tr.spans[0].attrs["log_only"])
}

func TestObserver_Chained_MultipleWithField(t *testing.T) {
	obs, mock, tr := newTestObserver()

	obs2 := obs.
		WithField("a", "1").
		WithField("b", "2").
		WithField("c", "3")

	obs2.Info(context.Background(), "msg")
	_, span := obs2.Start(context.Background(), "op")
	span.End()

	fieldMap := fieldsToMap(mock.entries[0].fields)
	assert.Equal(t, "1", fieldMap["a"])
	assert.Equal(t, "2", fieldMap["b"])
	assert.Equal(t, "3", fieldMap["c"])

	assert.Equal(t, "1", tr.spans[0].attrs["a"])
	assert.Equal(t, "2", tr.spans[0].attrs["b"])
	assert.Equal(t, "3", tr.spans[0].attrs["c"])
}

// --- WithField не мутирует родителя ---

func TestObserver_WithField_DoesNotMutateParent(t *testing.T) {
	obs, mock, tr := newTestObserver()

	obs2 := obs.WithField("a", "1")
	_ = obs2.WithField("b", "2")

	obs2.Info(context.Background(), "msg")
	_, span := obs2.Start(context.Background(), "op")
	span.End()

	fieldMap := fieldsToMap(mock.entries[0].fields)
	assert.Equal(t, "1", fieldMap["a"])
	assert.Empty(t, fieldMap["b"])

	assert.Equal(t, "1", tr.spans[0].attrs["a"])
	assert.Empty(t, tr.spans[0].attrs["b"])
}

// --- Observer.WithField сохраняет метаданные ---

func TestObserver_WithField_PreservesServiceName(t *testing.T) {
	obs, _, _ := newTestObserver()

	obs2 := obs.WithField("k", "v")

	assert.Equal(t, "test-service", obs2.ServiceName())
	assert.Equal(t, "test-env", obs2.Environment())
}

func TestObserver_WithComponent_PreservesServiceName(t *testing.T) {
	obs, _, _ := newTestObserver()

	obs2 := obs.WithComponent("auth")

	assert.Equal(t, "test-service", obs2.ServiceName())
	assert.Equal(t, "test-env", obs2.Environment())
}

// --- WithLogHook ---

func TestObserver_WithLogHook_ReturnsObserver(t *testing.T) {
	obs, _, _ := newTestObserver()
	hook := LogHookFunc(func(ctx context.Context, level Level, msg string) []Field { return nil })

	var _ = obs.WithLogHook(hook)
}

func TestObserver_WithLogHook_HookIsCalled(t *testing.T) {
	obs, mock, _ := newTestObserver()

	var called bool
	hook := LogHookFunc(func(ctx context.Context, level Level, msg string) []Field {
		called = true
		assert.Equal(t, LevelInfo, level)
		assert.Equal(t, "hello", msg)
		return nil
	})

	obs2 := obs.WithLogHook(hook)
	obs2.Info(context.Background(), "hello")

	assert.True(t, called)
	require.Len(t, mock.entries, 1)
}

func TestObserver_WithLogHook_AddsFieldsFromHook(t *testing.T) {
	obs, mock, _ := newTestObserver()

	hook := LogHookFunc(func(ctx context.Context, level Level, msg string) []Field {
		return []Field{String("hook_key", "hook_val")}
	})

	obs2 := obs.WithLogHook(hook)
	obs2.Info(context.Background(), "msg")

	require.Len(t, mock.entries, 1)
	fieldMap := fieldsToMap(mock.entries[0].fields)
	assert.Equal(t, "hook_val", fieldMap["hook_key"])
}

func TestObserver_WithLogHook_DoesNotAffectParent(t *testing.T) {
	obs, mock, _ := newTestObserver()

	var called bool
	hook := LogHookFunc(func(ctx context.Context, level Level, msg string) []Field {
		called = true
		return nil
	})

	_ = obs.WithLogHook(hook)
	obs.Info(context.Background(), "parent msg")

	assert.False(t, called, "hook should not be called on parent observer")
	require.Len(t, mock.entries, 1)
}

func TestObserver_WithLogHook_PreservesServiceName(t *testing.T) {
	obs, _, _ := newTestObserver()
	hook := LogHookFunc(func(ctx context.Context, level Level, msg string) []Field { return nil })

	obs2 := obs.WithLogHook(hook)

	assert.Equal(t, "test-service", obs2.ServiceName())
	assert.Equal(t, "test-env", obs2.Environment())
}

func TestObserver_WithLogHook_PreservesTracer(t *testing.T) {
	obs, _, tr := newTestObserver()
	hook := LogHookFunc(func(ctx context.Context, level Level, msg string) []Field { return nil })

	obs2 := obs.WithLogHook(hook)
	_, span := obs2.Start(context.Background(), "op")
	span.End()

	require.Len(t, tr.spans, 1)
	assert.Equal(t, "op", tr.spans[0].name)
}

func TestObserver_WithLogHook_MultipleHooks(t *testing.T) {
	obs, mock, _ := newTestObserver()

	hook1 := LogHookFunc(func(ctx context.Context, level Level, msg string) []Field {
		return []Field{String("from", "hook1")}
	})
	hook2 := LogHookFunc(func(ctx context.Context, level Level, msg string) []Field {
		return []Field{String("from2", "hook2")}
	})

	obs2 := obs.WithLogHook(hook1).WithLogHook(hook2)
	obs2.Info(context.Background(), "msg")

	require.Len(t, mock.entries, 1)
	fieldMap := fieldsToMap(mock.entries[0].fields)
	assert.Equal(t, "hook1", fieldMap["from"])
	assert.Equal(t, "hook2", fieldMap["from2"])
}

func TestObserver_WithLogHook_ChainsWithWithField(t *testing.T) {
	obs, mock, tr := newTestObserver()

	hook := LogHookFunc(func(ctx context.Context, level Level, msg string) []Field {
		return []Field{String("hook_key", "hook_val")}
	})

	obs2 := obs.WithField("version", "1.0").WithLogHook(hook)
	obs2.Info(context.Background(), "msg")
	_, span := obs2.Start(context.Background(), "op")
	span.End()

	require.Len(t, mock.entries, 1)
	fieldMap := fieldsToMap(mock.entries[0].fields)
	assert.Equal(t, "1.0", fieldMap["version"])
	assert.Equal(t, "hook_val", fieldMap["hook_key"])

	require.Len(t, tr.spans, 1)
	assert.Equal(t, "1.0", tr.spans[0].attrs["version"])
}

func TestObserver_WithLogHook_DoesNotAffectTraces(t *testing.T) {
	obs, _, tr := newTestObserver()

	hook := LogHookFunc(func(ctx context.Context, level Level, msg string) []Field {
		return []Field{String("hook_key", "hook_val")}
	})

	obs2 := obs.WithLogHook(hook)
	_, span := obs2.Start(context.Background(), "op")
	span.End()

	require.Len(t, tr.spans, 1)
	assert.Empty(t, tr.spans[0].attrs, "hook fields should not leak into traces")
}

// --- Observer возвращает Observer ---

func TestObserver_WithField_ReturnsObserver(t *testing.T) {
	obs, _, _ := newTestObserver()

	var _ = obs.WithField("k", "v")
	var _ = obs.WithFields(map[string]any{"k": "v"})
	var _ = obs.WithLogField("k", "v")
	var _ = obs.WithLogFields(map[string]any{"k": "v"})
	var _ = obs.WithTraceField("k", "v")
	var _ = obs.WithTraceFields(map[string]any{"k": "v"})
	var _ = obs.WithComponent("c")
	var _ = obs.WithLogHook(LogHookFunc(func(context.Context, Level, string) []Field { return nil }))
}

// --- Run ---

func TestObserver_Run_ContextCanceled(t *testing.T) {
	obs, _, _ := newTestObserver()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := obs.Run(ctx)
	assert.NoError(t, err)
}

func TestObserver_Run_WithLifecycle(t *testing.T) {
	log := &mockLogger{}
	tr := &mockTracer{}

	closeCalled := false
	obs := New("svc", "env", log, &mockMetrics{}, tr,
		WithLifecycle(
			func(ctx context.Context) <-chan error {
				return nil
			},
			func(ctx context.Context) error {
				closeCalled = true
				return nil
			},
		),
	)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := obs.Run(ctx)
	assert.NoError(t, err)
	assert.True(t, closeCalled)
}

func TestObserver_Run_CloseFuncGetsLiveContext(t *testing.T) {
	var closeErr error
	var closeDeadline bool
	obs := New("svc", "env", &mockLogger{}, &mockMetrics{}, &mockTracer{},
		WithLifecycle(
			func(ctx context.Context) <-chan error { return nil },
			func(ctx context.Context) error {
				closeErr = ctx.Err()
				_, closeDeadline = ctx.Deadline()
				return nil
			},
		),
	)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	require.NoError(t, obs.Run(ctx))
	assert.NoError(t, closeErr, "closeFunc должен получать неотменённый контекст")
	assert.True(t, closeDeadline, "контекст closeFunc должен иметь таймаут")
}

func TestObserver_Run_AppUp_WithoutAppVersion(t *testing.T) {
	metrics := &captureMetrics{}
	obs := New("svc", "env", &mockLogger{}, metrics, &mockTracer{})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.NoError(t, obs.Run(ctx))

	assert.Equal(t, "app_up", metrics.gaugeName)
	assert.Equal(t, []string{"service", "environment", "observability_version"}, metrics.gaugeLabels)
	assert.Equal(t, float64(1), metrics.gauge.value)
	assert.Equal(t, []KeyValue{
		{Key: "service", Value: "svc"},
		{Key: "environment", Value: "env"},
		{Key: "observability_version", Value: Version()},
	}, metrics.gauge.attrs)
}

func TestObserver_Run_AppUp_WithAppVersion(t *testing.T) {
	metrics := &captureMetrics{}
	// Подчёркивания в версии нормализуются в точки для лейбла app_version.
	obs := New("svc", "env", &mockLogger{}, metrics, &mockTracer{}, WithAppVersion("1_2_3"))

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.NoError(t, obs.Run(ctx))

	assert.Equal(t, "app_up", metrics.gaugeName)
	assert.Equal(t, []string{"service", "environment", "observability_version", "app_version"}, metrics.gaugeLabels)
	assert.Equal(t, float64(1), metrics.gauge.value)
	assert.Equal(t, []KeyValue{
		{Key: "service", Value: "svc"},
		{Key: "environment", Value: "env"},
		{Key: "observability_version", Value: Version()},
		{Key: "app_version", Value: "1.2.3"},
	}, metrics.gauge.attrs)
}

// --- Register ---

func TestObserver_Register_RunnablesStartAndStopWithContext(t *testing.T) {
	obs, _, _ := newTestObserver()

	var a, b atomic.Bool
	obs.Register(
		func(ctx context.Context) error { a.Store(true); <-ctx.Done(); return nil },
		func(ctx context.Context) error { b.Store(true); <-ctx.Done(); return nil },
	)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- obs.Run(ctx) }()

	require.Eventually(t, func() bool { return a.Load() && b.Load() }, time.Second, time.Millisecond)
	cancel()

	select {
	case err := <-done:
		assert.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("Run did not return after ctx cancel")
	}
}

func TestObserver_Register_RunnableErrorStopsOthersAndReturns(t *testing.T) {
	obs, _, _ := newTestObserver()

	boom := errors.New("boom")
	stopped := make(chan struct{})
	obs.Register(
		func(context.Context) error { return boom },
		func(ctx context.Context) error { <-ctx.Done(); close(stopped); return nil },
	)

	err := obs.Run(context.Background())
	assert.ErrorIs(t, err, boom)

	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("sibling runnable was not cancelled on peer error")
	}
}

// Реестр общий с производными Observer'ами: регистрация на WithComponent
// попадает в Run корневого Observer'а.
func TestObserver_Register_SharedWithDerived(t *testing.T) {
	obs, _, _ := newTestObserver()

	var started atomic.Bool
	obs.WithComponent("kafka").Register(func(ctx context.Context) error {
		started.Store(true)
		<-ctx.Done()
		return nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- obs.Run(ctx) }()

	require.Eventually(t, started.Load, time.Second, time.Millisecond)
	cancel()
	assert.NoError(t, <-done)
}

// --- helpers ---

func fieldsToMap(fields []Field) map[string]any {
	m := make(map[string]any)
	for _, f := range fields {
		m[f.Key()] = f.Value()
	}
	return m
}
