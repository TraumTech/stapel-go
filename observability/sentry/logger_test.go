package observabilitysentry

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/getsentry/sentry-go"
	"github.com/stretchr/testify/require"

	"github.com/TraumTech/stapel-go/observability"
)

const testDSN = "https://public@example.com/1"

// flushCountingTransport оборачивает штатный sentry.MockTransport, добавляя
// счётчик вызовов Flush — нужен, чтобы проверить flush на Fatal-пути.
type flushCountingTransport struct {
	*sentry.MockTransport
	flushes int
}

func (t *flushCountingTransport) Flush(d time.Duration) bool {
	t.flushes++
	return t.MockTransport.Flush(d)
}

// recordedCall фиксирует вызов внутреннего логгера для проверки pass-through.
type recordedCall struct {
	level observability.Level
	msg   string
}

// recordingLogger — фейковый observability.Logger: всё запоминает и НЕ вызывает
// os.Exit на Fatal, что позволяет тестировать путь Fatal.
type recordingLogger struct {
	calls []recordedCall
}

func (l *recordingLogger) record(level observability.Level, msg string) {
	l.calls = append(l.calls, recordedCall{level: level, msg: msg})
}

func (l *recordingLogger) Debug(_ context.Context, msg string, _ ...observability.Field) {
	l.record(observability.LevelDebug, msg)
}
func (l *recordingLogger) Debugf(_ context.Context, format string, _ ...any) {
	l.record(observability.LevelDebug, format)
}
func (l *recordingLogger) Info(_ context.Context, msg string, _ ...observability.Field) {
	l.record(observability.LevelInfo, msg)
}
func (l *recordingLogger) Infof(_ context.Context, format string, _ ...any) {
	l.record(observability.LevelInfo, format)
}
func (l *recordingLogger) Warn(_ context.Context, msg string, _ ...observability.Field) {
	l.record(observability.LevelWarn, msg)
}
func (l *recordingLogger) Warnf(_ context.Context, format string, _ ...any) {
	l.record(observability.LevelWarn, format)
}
func (l *recordingLogger) Error(_ context.Context, msg string, _ ...observability.Field) {
	l.record(observability.LevelError, msg)
}
func (l *recordingLogger) Errorf(_ context.Context, format string, _ ...any) {
	l.record(observability.LevelError, format)
}
func (l *recordingLogger) Fatal(_ context.Context, msg string, _ ...observability.Field) {
	l.record(observability.LevelError, msg)
}
func (l *recordingLogger) Fatalf(_ context.Context, format string, _ ...any) {
	l.record(observability.LevelError, format)
}
func (l *recordingLogger) Log(_ context.Context, level observability.Level, msg string, _ ...observability.Field) {
	l.record(level, msg)
}
func (l *recordingLogger) Logf(_ context.Context, level observability.Level, format string, _ ...any) {
	l.record(level, format)
}

// newTestHubCtx создаёт Hub со штатным MockTransport и кладёт его в контекст.
func newTestHubCtx(t *testing.T) (context.Context, *sentry.MockTransport) {
	t.Helper()
	transport := &sentry.MockTransport{}
	ctx := bindHub(t, transport)
	return ctx, transport
}

// bindHub создаёт клиент с заданным транспортом и возвращает контекст с Hub.
func bindHub(t *testing.T, transport sentry.Transport) context.Context {
	t.Helper()
	client, err := sentry.NewClient(sentry.ClientOptions{
		Dsn:       testDSN,
		Transport: transport,
	})
	require.NoError(t, err)
	hub := sentry.NewHub(client, sentry.NewScope())
	return sentry.SetHubOnContext(context.Background(), hub)
}

func TestCaptureExceptionOnError(t *testing.T) {
	ctx, transport := newTestHubCtx(t)
	inner := &recordingLogger{}
	log := WrapLogger(inner)

	wantErr := errors.New("boom")
	log.Error(ctx, "operation failed",
		observability.String("service", "svc"),
		observability.String("custom", "v"),
		observability.Err(wantErr),
	)

	events := transport.Events()
	require.Len(t, events, 1)
	e := events[0]
	require.Equal(t, sentry.LevelError, e.Level)
	require.NotEmpty(t, e.Exception, "ошибка должна уйти как exception")
	require.Equal(t, "boom", e.Exception[len(e.Exception)-1].Value)
	require.Equal(t, "svc", e.Tags["service"], "известный ключ -> tag")
	require.Equal(t, "v", e.Extra["custom"], "прочие поля -> extra")

	// pass-through: внутренний логгер получил вызов.
	require.Equal(t, []recordedCall{{level: observability.LevelError, msg: "operation failed"}}, inner.calls)
}

func TestCaptureMessageWhenNoError(t *testing.T) {
	ctx, transport := newTestHubCtx(t)
	log := WrapLogger(&recordingLogger{})

	log.Error(ctx, "no error field")

	events := transport.Events()
	require.Len(t, events, 1)
	require.Equal(t, "no error field", events[0].Message)
	require.Empty(t, events[0].Exception)
}

func TestInfoBecomesBreadcrumb(t *testing.T) {
	ctx, transport := newTestHubCtx(t)
	log := WrapLogger(&recordingLogger{})

	// Info -> breadcrumb (событие не отправляется).
	log.Info(ctx, "step done", observability.String("k", "v"))
	require.Empty(t, transport.Events(), "Info не должен слать событие")

	// Последующая ошибка прикрепляет breadcrumb к событию.
	log.Error(ctx, "later failure")
	events := transport.Events()
	require.Len(t, events, 1)
	require.NotEmpty(t, events[0].Breadcrumbs)
	require.Equal(t, "step done", events[0].Breadcrumbs[len(events[0].Breadcrumbs)-1].Message)
}

func TestDebugBelowThresholdIgnored(t *testing.T) {
	ctx, transport := newTestHubCtx(t)
	log := WrapLogger(&recordingLogger{})

	log.Debug(ctx, "noisy")
	log.Error(ctx, "fail")

	events := transport.Events()
	require.Len(t, events, 1)
	require.Empty(t, events[0].Breadcrumbs, "Debug не должен оставлять breadcrumb")
}

func TestFatalCapturesAndFlushesBeforeInner(t *testing.T) {
	transport := &flushCountingTransport{MockTransport: &sentry.MockTransport{}}
	ctx := bindHub(t, transport)
	inner := &recordingLogger{}
	log := WrapLogger(inner)

	log.Fatal(ctx, "fatal failure", observability.Err(errors.New("dead")))

	events := transport.Events()
	require.Len(t, events, 1)
	require.Equal(t, sentry.LevelFatal, events[0].Level)
	require.Positive(t, transport.flushes, "перед выходом должен быть flush")
	// Внутренний логгер вызван после capture (в реальном логгере здесь os.Exit).
	require.Len(t, inner.calls, 1)
}

func TestNoClientIsPassThrough(t *testing.T) {
	// Hub без клиента (Sentry не инициализирован) — декоратор не падает и не шлёт.
	hub := sentry.NewHub(nil, sentry.NewScope())
	ctx := sentry.SetHubOnContext(context.Background(), hub)
	inner := &recordingLogger{}
	log := WrapLogger(inner)

	require.NotPanics(t, func() {
		log.Error(ctx, "fail", observability.Err(errors.New("x")))
	})
	require.Len(t, inner.calls, 1, "вызов всё равно проходит во внутренний логгер")
}

func TestCustomLevels(t *testing.T) {
	ctx, transport := newTestHubCtx(t)
	// Захватываем уже с Warn, breadcrumbs с Debug.
	log := WrapLogger(&recordingLogger{},
		WithCaptureLevel(observability.LevelWarn),
		WithBreadcrumbLevel(observability.LevelDebug),
	)

	log.Warn(ctx, "warning as event")
	events := transport.Events()
	require.Len(t, events, 1)
	require.Equal(t, sentry.LevelWarning, events[0].Level)
}
