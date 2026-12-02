package observability

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// --- withLoggerField / withLoggerFields ---

func TestWithLoggerField_WrapsLogger(t *testing.T) {
	mock := &mockLogger{}

	el := withLoggerField(mock, String("k", "v"))

	assert.IsType(t, &enrichedLogger{}, el)
	assert.Equal(t, mock, el.Logger)
	require.Len(t, el.fields, 1)
	assert.Equal(t, "k", el.fields[0].Key())
}

func TestWithLoggerField_FlattensNested(t *testing.T) {
	mock := &mockLogger{}

	el1 := withLoggerField(mock, String("a", "1"))
	el2 := withLoggerField(el1, String("b", "2"))

	assert.Equal(t, mock, el2.Logger)
	require.Len(t, el2.fields, 2)
	assert.Equal(t, "a", el2.fields[0].Key())
	assert.Equal(t, "b", el2.fields[1].Key())
}

func TestWithLoggerFields_WrapsLogger(t *testing.T) {
	mock := &mockLogger{}

	el := withLoggerFields(mock, []Field{String("a", "1"), Int("b", 2)})

	assert.Equal(t, mock, el.Logger)
	require.Len(t, el.fields, 2)
}

func TestWithLoggerFields_FlattensNested(t *testing.T) {
	mock := &mockLogger{}

	el1 := withLoggerFields(mock, []Field{String("a", "1")})
	el2 := withLoggerFields(el1, []Field{String("b", "2"), String("c", "3")})

	assert.Equal(t, mock, el2.Logger)
	require.Len(t, el2.fields, 3)
}

func TestWithLoggerField_DoesNotMutateOriginal(t *testing.T) {
	mock := &mockLogger{}

	el1 := withLoggerField(mock, String("a", "1"))
	_ = withLoggerField(el1, String("b", "2"))

	require.Len(t, el1.fields, 1)
	assert.Equal(t, "a", el1.fields[0].Key())
}

// --- Все уровни логирования ---

func TestEnrichedLogger_Debug(t *testing.T) {
	mock := &mockLogger{}
	el := withLoggerField(mock, String("env", "test"))

	el.Debug(context.Background(), "msg", String("k", "v"))

	require.Len(t, mock.entries, 1)
	assert.Equal(t, "debug", mock.entries[0].level)
	assert.Equal(t, "msg", mock.entries[0].msg)
	require.Len(t, mock.entries[0].fields, 2)
	assert.Equal(t, "env", mock.entries[0].fields[0].Key())
	assert.Equal(t, "k", mock.entries[0].fields[1].Key())
}

func TestEnrichedLogger_Debugf(t *testing.T) {
	mock := &mockLogger{}
	el := withLoggerField(mock, String("env", "test"))

	el.Debugf(context.Background(), "count=%d", 42)

	require.Len(t, mock.entries, 1)
	assert.Equal(t, "debug", mock.entries[0].level)
	assert.Equal(t, "count=42", mock.entries[0].msg)
	require.Len(t, mock.entries[0].fields, 1)
	assert.Equal(t, "env", mock.entries[0].fields[0].Key())
}

func TestEnrichedLogger_Info(t *testing.T) {
	mock := &mockLogger{}
	el := withLoggerField(mock, String("env", "test"))

	el.Info(context.Background(), "msg", String("k", "v"))

	require.Len(t, mock.entries, 1)
	assert.Equal(t, "info", mock.entries[0].level)
	require.Len(t, mock.entries[0].fields, 2)
	assert.Equal(t, "env", mock.entries[0].fields[0].Key())
	assert.Equal(t, "k", mock.entries[0].fields[1].Key())
}

func TestEnrichedLogger_Infof(t *testing.T) {
	mock := &mockLogger{}
	el := withLoggerField(mock, String("env", "test"))

	el.Infof(context.Background(), "hello %s", "world")

	require.Len(t, mock.entries, 1)
	assert.Equal(t, "info", mock.entries[0].level)
	assert.Equal(t, "hello world", mock.entries[0].msg)
	require.Len(t, mock.entries[0].fields, 1)
}

func TestEnrichedLogger_Warn(t *testing.T) {
	mock := &mockLogger{}
	el := withLoggerField(mock, String("env", "test"))

	el.Warn(context.Background(), "msg")

	require.Len(t, mock.entries, 1)
	assert.Equal(t, "warn", mock.entries[0].level)
	require.Len(t, mock.entries[0].fields, 1)
	assert.Equal(t, "env", mock.entries[0].fields[0].Key())
}

func TestEnrichedLogger_Warnf(t *testing.T) {
	mock := &mockLogger{}
	el := withLoggerField(mock, String("env", "test"))

	el.Warnf(context.Background(), "warn %s", "detail")

	require.Len(t, mock.entries, 1)
	assert.Equal(t, "warn", mock.entries[0].level)
	assert.Equal(t, "warn detail", mock.entries[0].msg)
}

func TestEnrichedLogger_Error(t *testing.T) {
	mock := &mockLogger{}
	el := withLoggerField(mock, String("env", "test"))

	el.Error(context.Background(), "msg")

	require.Len(t, mock.entries, 1)
	assert.Equal(t, "error", mock.entries[0].level)
	require.Len(t, mock.entries[0].fields, 1)
}

func TestEnrichedLogger_Errorf(t *testing.T) {
	mock := &mockLogger{}
	el := withLoggerField(mock, String("env", "test"))

	el.Errorf(context.Background(), "err: %v", "timeout")

	require.Len(t, mock.entries, 1)
	assert.Equal(t, "error", mock.entries[0].level)
	assert.Equal(t, "err: timeout", mock.entries[0].msg)
}

func TestEnrichedLogger_Fatal(t *testing.T) {
	mock := &mockLogger{}
	el := withLoggerField(mock, String("env", "test"))

	el.Fatal(context.Background(), "msg")

	require.Len(t, mock.entries, 1)
	assert.Equal(t, "fatal", mock.entries[0].level)
	require.Len(t, mock.entries[0].fields, 1)
}

func TestEnrichedLogger_Fatalf(t *testing.T) {
	mock := &mockLogger{}
	el := withLoggerField(mock, String("env", "test"))

	el.Fatalf(context.Background(), "fatal %d", 1)

	require.Len(t, mock.entries, 1)
	assert.Equal(t, "fatal", mock.entries[0].level)
	assert.Equal(t, "fatal 1", mock.entries[0].msg)
}

// --- Несколько полей ---

func TestEnrichedLogger_MultipleFields(t *testing.T) {
	mock := &mockLogger{}
	el := withLoggerFields(mock, []Field{
		String("service", "api"),
		String("env", "prod"),
	})

	el.Info(context.Background(), "msg", Int("status", 200))

	require.Len(t, mock.entries, 1)
	fields := mock.entries[0].fields
	require.Len(t, fields, 3)
	assert.Equal(t, "service", fields[0].Key())
	assert.Equal(t, "env", fields[1].Key())
	assert.Equal(t, "status", fields[2].Key())
}

// --- enrichedLogger поверх enrichedLogger (flattening) ---

func TestEnrichedLogger_ChainedFields(t *testing.T) {
	mock := &mockLogger{}

	el := withLoggerField(mock, String("a", "1"))
	el = withLoggerField(el, String("b", "2"))
	el = withLoggerField(el, String("c", "3"))

	el.Info(context.Background(), "msg")

	require.Len(t, mock.entries, 1)
	fields := mock.entries[0].fields
	require.Len(t, fields, 3)
	assert.Equal(t, "a", fields[0].Key())
	assert.Equal(t, "b", fields[1].Key())
	assert.Equal(t, "c", fields[2].Key())
}

// --- Без полей (пустой enrichedLogger) ---

func TestEnrichedLogger_NoFields(t *testing.T) {
	mock := &mockLogger{}
	el := withLoggerFields(mock, nil)

	el.Info(context.Background(), "msg", String("k", "v"))

	require.Len(t, mock.entries, 1)
	assert.Len(t, mock.entries[0].fields, 1)
	assert.Equal(t, "k", mock.entries[0].fields[0].Key())
}

// --- enrichedLogger реализует Logger ---

func TestEnrichedLogger_ImplementsLogger(t *testing.T) {
	mock := &mockLogger{}
	el := withLoggerField(mock, String("k", "v"))

	var _ Logger = el
}
