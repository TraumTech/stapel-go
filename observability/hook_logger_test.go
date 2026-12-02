package observability

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// --- test helpers ---

type logEntry struct {
	level  string
	msg    string
	fields []Field
}

// mockLogger записывает все вызовы для проверки в тестах.
type mockLogger struct {
	entries []logEntry
}

func (l *mockLogger) record(level, msg string, fields []Field) {
	l.entries = append(l.entries, logEntry{level: level, msg: msg, fields: fields})
}

func (l *mockLogger) Debug(_ context.Context, msg string, fields ...Field) {
	l.record("debug", msg, fields)
}
func (l *mockLogger) Debugf(_ context.Context, format string, args ...any) {}
func (l *mockLogger) Info(_ context.Context, msg string, fields ...Field) {
	l.record("info", msg, fields)
}
func (l *mockLogger) Infof(_ context.Context, format string, args ...any) {}
func (l *mockLogger) Warn(_ context.Context, msg string, fields ...Field) {
	l.record("warn", msg, fields)
}
func (l *mockLogger) Warnf(_ context.Context, format string, args ...any) {}
func (l *mockLogger) Error(_ context.Context, msg string, fields ...Field) {
	l.record("error", msg, fields)
}
func (l *mockLogger) Errorf(_ context.Context, format string, args ...any) {}
func (l *mockLogger) Fatal(_ context.Context, msg string, fields ...Field) {
	l.record("fatal", msg, fields)
}
func (l *mockLogger) Fatalf(_ context.Context, format string, args ...any) {}
func (l *mockLogger) Log(_ context.Context, level Level, msg string, fields ...Field) {
	var lvl string
	switch level {
	case LevelDebug:
		lvl = "debug"
	case LevelInfo:
		lvl = "info"
	case LevelWarn:
		lvl = "warn"
	case LevelError:
		lvl = "error"
	default:
		lvl = "debug"
	}
	l.record(lvl, msg, fields)
}
func (l *mockLogger) Logf(_ context.Context, level Level, format string, args ...any) {}

type hookCall struct {
	level Level
	msg   string
}

type recordingHook struct {
	calls []hookCall
}

func (h *recordingHook) OnLog(_ context.Context, level Level, msg string) []Field {
	h.calls = append(h.calls, hookCall{level: level, msg: msg})
	return nil
}

// --- WithLogHook ---

func TestWithLogHook_WrapsLogger(t *testing.T) {
	mock := &mockLogger{}
	hook := &recordingHook{}

	wrapped := WithLogHook(mock, hook)

	assert.IsType(t, &hookLogger{}, wrapped)
}

func TestWithLogHook_FlattensNestedHookLoggers(t *testing.T) {
	mock := &mockLogger{}
	hook1 := &recordingHook{}
	hook2 := &recordingHook{}

	wrapped1 := WithLogHook(mock, hook1)
	wrapped2 := WithLogHook(wrapped1, hook2)

	hl := wrapped2.(*hookLogger)
	assert.Len(t, hl.hooks, 2)
	// Внутренний логгер — оригинальный mock, а не hookLogger.
	assert.Equal(t, mock, hl.Logger)
}

// --- Все уровни логирования ---

func TestHookLogger_Debug(t *testing.T) {
	mock := &mockLogger{}
	hook := &recordingHook{}
	log := WithLogHook(mock, hook)

	log.Debug(context.Background(), "debug msg", String("k", "v"))

	require.Len(t, hook.calls, 1)
	assert.Equal(t, LevelDebug, hook.calls[0].level)
	assert.Equal(t, "debug msg", hook.calls[0].msg)

	require.Len(t, mock.entries, 1)
	assert.Equal(t, "debug", mock.entries[0].level)
	assert.Equal(t, "debug msg", mock.entries[0].msg)
	assert.Equal(t, "k", mock.entries[0].fields[0].Key())
}

func TestHookLogger_Debugf(t *testing.T) {
	mock := &mockLogger{}
	hook := &recordingHook{}
	log := WithLogHook(mock, hook)

	log.Debugf(context.Background(), "formatted %s", "msg")

	require.Len(t, hook.calls, 1)
	assert.Equal(t, LevelDebug, hook.calls[0].level)
	assert.Equal(t, "formatted msg", hook.calls[0].msg)

	require.Len(t, mock.entries, 1)
	assert.Equal(t, "debug", mock.entries[0].level)
	assert.Equal(t, "formatted msg", mock.entries[0].msg)
}

func TestHookLogger_Info(t *testing.T) {
	mock := &mockLogger{}
	hook := &recordingHook{}
	log := WithLogHook(mock, hook)

	log.Info(context.Background(), "info msg")

	require.Len(t, hook.calls, 1)
	assert.Equal(t, LevelInfo, hook.calls[0].level)

	require.Len(t, mock.entries, 1)
	assert.Equal(t, "info", mock.entries[0].level)
}

func TestHookLogger_Infof(t *testing.T) {
	mock := &mockLogger{}
	hook := &recordingHook{}
	log := WithLogHook(mock, hook)

	log.Infof(context.Background(), "count=%d", 42)

	require.Len(t, hook.calls, 1)
	assert.Equal(t, LevelInfo, hook.calls[0].level)
	assert.Equal(t, "count=42", hook.calls[0].msg)

	require.Len(t, mock.entries, 1)
	assert.Equal(t, "info", mock.entries[0].level)
	assert.Equal(t, "count=42", mock.entries[0].msg)
}

func TestHookLogger_Warn(t *testing.T) {
	mock := &mockLogger{}
	hook := &recordingHook{}
	log := WithLogHook(mock, hook)

	log.Warn(context.Background(), "warn msg")

	require.Len(t, hook.calls, 1)
	assert.Equal(t, LevelWarn, hook.calls[0].level)

	require.Len(t, mock.entries, 1)
	assert.Equal(t, "warn", mock.entries[0].level)
}

func TestHookLogger_Warnf(t *testing.T) {
	mock := &mockLogger{}
	hook := &recordingHook{}
	log := WithLogHook(mock, hook)

	log.Warnf(context.Background(), "warn %s", "detail")

	require.Len(t, hook.calls, 1)
	assert.Equal(t, LevelWarn, hook.calls[0].level)
	assert.Equal(t, "warn detail", hook.calls[0].msg)
}

func TestHookLogger_Error(t *testing.T) {
	mock := &mockLogger{}
	hook := &recordingHook{}
	log := WithLogHook(mock, hook)

	log.Error(context.Background(), "error msg")

	require.Len(t, hook.calls, 1)
	assert.Equal(t, LevelError, hook.calls[0].level)

	require.Len(t, mock.entries, 1)
	assert.Equal(t, "error", mock.entries[0].level)
}

func TestHookLogger_Errorf(t *testing.T) {
	mock := &mockLogger{}
	hook := &recordingHook{}
	log := WithLogHook(mock, hook)

	log.Errorf(context.Background(), "err: %v", "timeout")

	require.Len(t, hook.calls, 1)
	assert.Equal(t, LevelError, hook.calls[0].level)
	assert.Equal(t, "err: timeout", hook.calls[0].msg)
}

func TestHookLogger_Fatal(t *testing.T) {
	mock := &mockLogger{}
	hook := &recordingHook{}
	log := WithLogHook(mock, hook)

	log.Fatal(context.Background(), "fatal msg")

	require.Len(t, hook.calls, 1)
	assert.Equal(t, LevelError, hook.calls[0].level)

	require.Len(t, mock.entries, 1)
	assert.Equal(t, "fatal", mock.entries[0].level)
}

func TestHookLogger_Fatalf(t *testing.T) {
	mock := &mockLogger{}
	hook := &recordingHook{}
	log := WithLogHook(mock, hook)

	log.Fatalf(context.Background(), "fatal %d", 1)

	require.Len(t, hook.calls, 1)
	assert.Equal(t, LevelError, hook.calls[0].level)
	assert.Equal(t, "fatal 1", hook.calls[0].msg)
}

// --- Хук добавляет поля ---

func TestHookLogger_HookAddsFields(t *testing.T) {
	mock := &mockLogger{}
	hook := LogHookFunc(func(_ context.Context, _ Level, _ string) []Field {
		return []Field{String("hook_key", "hook_val")}
	})
	log := WithLogHook(mock, hook)

	log.Info(context.Background(), "msg", String("user_key", "user_val"))

	require.Len(t, mock.entries, 1)
	fields := mock.entries[0].fields
	require.Len(t, fields, 2)
	assert.Equal(t, "user_key", fields[0].Key())
	assert.Equal(t, "hook_key", fields[1].Key())
}

func TestHookLogger_HookAddsFields_Formatf(t *testing.T) {
	mock := &mockLogger{}
	hook := LogHookFunc(func(_ context.Context, _ Level, _ string) []Field {
		return []Field{String("extra", "yes")}
	})
	log := WithLogHook(mock, hook)

	log.Infof(context.Background(), "hello %s", "world")

	require.Len(t, mock.entries, 1)
	fields := mock.entries[0].fields
	require.Len(t, fields, 1)
	assert.Equal(t, "extra", fields[0].Key())
}

func TestHookLogger_HookReturnsNil(t *testing.T) {
	mock := &mockLogger{}
	hook := LogHookFunc(func(_ context.Context, _ Level, _ string) []Field {
		return nil
	})
	log := WithLogHook(mock, hook)

	log.Info(context.Background(), "msg", String("k", "v"))

	require.Len(t, mock.entries, 1)
	assert.Len(t, mock.entries[0].fields, 1)
}

// --- Несколько хуков ---

func TestHookLogger_MultipleHooks(t *testing.T) {
	mock := &mockLogger{}
	hook1 := LogHookFunc(func(_ context.Context, _ Level, _ string) []Field {
		return []Field{String("from", "hook1")}
	})
	hook2 := LogHookFunc(func(_ context.Context, _ Level, _ string) []Field {
		return []Field{String("from", "hook2")}
	})

	log := WithLogHook(mock, hook1)
	log = WithLogHook(log, hook2)

	log.Info(context.Background(), "msg")

	require.Len(t, mock.entries, 1)
	fields := mock.entries[0].fields
	require.Len(t, fields, 2)
	assert.Equal(t, "hook1", fields[0].Value())
	assert.Equal(t, "hook2", fields[1].Value())
}

func TestHookLogger_MultipleHooks_AllCalled(t *testing.T) {
	mock := &mockLogger{}
	rec1 := &recordingHook{}
	rec2 := &recordingHook{}

	log := WithLogHook(mock, rec1)
	log = WithLogHook(log, rec2)

	log.Error(context.Background(), "err")

	require.Len(t, rec1.calls, 1)
	require.Len(t, rec2.calls, 1)
	assert.Equal(t, "err", rec1.calls[0].msg)
	assert.Equal(t, "err", rec2.calls[0].msg)
}

// --- Хук получает контекст ---

type testCtxKey struct{}

func TestHookLogger_HookReceivesContext(t *testing.T) {
	mock := &mockLogger{}
	hook := LogHookFunc(func(ctx context.Context, _ Level, _ string) []Field {
		if v, ok := ctx.Value(testCtxKey{}).(string); ok {
			return []Field{String("ctx_val", v)}
		}
		return nil
	})
	log := WithLogHook(mock, hook)

	ctx := context.WithValue(context.Background(), testCtxKey{}, "from-ctx")
	log.Info(ctx, "msg")

	require.Len(t, mock.entries, 1)
	fields := mock.entries[0].fields
	require.Len(t, fields, 1)
	assert.Equal(t, "ctx_val", fields[0].Key())
	assert.Equal(t, "from-ctx", fields[0].Value())
}

// --- WithLogHook на hookLogger ---

func TestHookLogger_WithLogHook_AddsHook(t *testing.T) {
	mock := &mockLogger{}
	hook1 := &recordingHook{}
	hook2 := &recordingHook{}

	log := WithLogHook(mock, hook1)
	log = WithLogHook(log, hook2)

	log.Info(context.Background(), "test")

	require.Len(t, hook1.calls, 1)
	require.Len(t, hook2.calls, 1)
}
