package observabilityzerolog

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/TraumTech/stapel-go/observability"
)

func newTestLogger(buf *bytes.Buffer) *Logger {
	return NewLogger(Config{
		Level:  observability.LevelDebug,
		Output: buf,
	})
}

func parseLine(t *testing.T, buf *bytes.Buffer) map[string]any {
	t.Helper()
	var m map[string]any
	require.NoError(t, json.Unmarshal(buf.Bytes(), &m))
	return m
}

func parseLines(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	var results []map[string]any
	dec := json.NewDecoder(buf)
	for dec.More() {
		var m map[string]any
		require.NoError(t, dec.Decode(&m))
		results = append(results, m)
	}
	return results
}

// --- Log levels ---

func TestLogger_Debug(t *testing.T) {
	var buf bytes.Buffer
	l := newTestLogger(&buf)

	l.Debug(context.Background(), "debug message")

	m := parseLine(t, &buf)
	assert.Equal(t, "debug", m["level"])
	assert.Equal(t, "debug message", m["message"])
}

func TestLogger_Info(t *testing.T) {
	var buf bytes.Buffer
	l := newTestLogger(&buf)

	l.Info(context.Background(), "info message")

	m := parseLine(t, &buf)
	assert.Equal(t, "info", m["level"])
	assert.Equal(t, "info message", m["message"])
}

func TestLogger_Warn(t *testing.T) {
	var buf bytes.Buffer
	l := newTestLogger(&buf)

	l.Warn(context.Background(), "warn message")

	m := parseLine(t, &buf)
	assert.Equal(t, "warn", m["level"])
	assert.Equal(t, "warn message", m["message"])
}

func TestLogger_Error(t *testing.T) {
	var buf bytes.Buffer
	l := newTestLogger(&buf)

	l.Error(context.Background(), "error message")

	m := parseLine(t, &buf)
	assert.Equal(t, "error", m["level"])
	assert.Equal(t, "error message", m["message"])
}

// --- Format methods ---

func TestLogger_Debugf(t *testing.T) {
	var buf bytes.Buffer
	l := newTestLogger(&buf)

	l.Debugf(context.Background(), "count: %d", 42)

	m := parseLine(t, &buf)
	assert.Equal(t, "debug", m["level"])
	assert.Equal(t, "count: 42", m["message"])
}

func TestLogger_Infof(t *testing.T) {
	var buf bytes.Buffer
	l := newTestLogger(&buf)

	l.Infof(context.Background(), "hello %s", "world")

	m := parseLine(t, &buf)
	assert.Equal(t, "info", m["level"])
	assert.Equal(t, "hello world", m["message"])
}

func TestLogger_Warnf(t *testing.T) {
	var buf bytes.Buffer
	l := newTestLogger(&buf)

	l.Warnf(context.Background(), "warning %d", 1)

	m := parseLine(t, &buf)
	assert.Equal(t, "warn", m["level"])
	assert.Equal(t, "warning 1", m["message"])
}

func TestLogger_Errorf(t *testing.T) {
	var buf bytes.Buffer
	l := newTestLogger(&buf)

	l.Errorf(context.Background(), "error: %s", "fail")

	m := parseLine(t, &buf)
	assert.Equal(t, "error", m["level"])
	assert.Equal(t, "error: fail", m["message"])
}

// --- Fields ---

func TestLogger_StringField(t *testing.T) {
	var buf bytes.Buffer
	l := newTestLogger(&buf)

	l.Info(context.Background(), "msg", observability.String("key", "value"))

	m := parseLine(t, &buf)
	assert.Equal(t, "value", m["key"])
}

func TestLogger_IntField(t *testing.T) {
	var buf bytes.Buffer
	l := newTestLogger(&buf)

	l.Info(context.Background(), "msg", observability.Int("count", 42))

	m := parseLine(t, &buf)
	assert.EqualValues(t, 42, m["count"])
}

func TestLogger_Int64Field(t *testing.T) {
	var buf bytes.Buffer
	l := newTestLogger(&buf)

	l.Info(context.Background(), "msg", observability.Int64("big", 9999999999))

	m := parseLine(t, &buf)
	assert.EqualValues(t, 9999999999, m["big"])
}

func TestLogger_Float64Field(t *testing.T) {
	var buf bytes.Buffer
	l := newTestLogger(&buf)

	l.Info(context.Background(), "msg", observability.Float64("pi", 3.14))

	m := parseLine(t, &buf)
	assert.InDelta(t, 3.14, m["pi"], 0.001)
}

func TestLogger_BoolField(t *testing.T) {
	var buf bytes.Buffer
	l := newTestLogger(&buf)

	l.Info(context.Background(), "msg", observability.Bool("ok", true))

	m := parseLine(t, &buf)
	assert.Equal(t, true, m["ok"])
}

func TestLogger_ErrField(t *testing.T) {
	var buf bytes.Buffer
	l := newTestLogger(&buf)

	l.Info(context.Background(), "msg", observability.Err(errors.New("something broke")))

	m := parseLine(t, &buf)
	assert.Equal(t, "something broke", m["error"])
}

func TestLogger_DurationField(t *testing.T) {
	var buf bytes.Buffer
	l := newTestLogger(&buf)

	l.Info(context.Background(), "msg", observability.Duration("elapsed", 500*time.Millisecond))

	m := parseLine(t, &buf)
	assert.NotNil(t, m["elapsed"])
}

func TestLogger_FallbackField(t *testing.T) {
	var buf bytes.Buffer
	l := newTestLogger(&buf)

	l.Info(context.Background(), "msg", observability.Any("custom", struct{ X int }{X: 1}))

	m := parseLine(t, &buf)
	assert.Equal(t, "{1}", m["custom"])
}

func TestLogger_MultipleFields(t *testing.T) {
	var buf bytes.Buffer
	l := newTestLogger(&buf)

	l.Info(context.Background(), "request",
		observability.String("method", "GET"),
		observability.Int("status", 200),
		observability.Float64("duration", 0.05),
	)

	m := parseLine(t, &buf)
	assert.Equal(t, "request", m["message"])
	assert.Equal(t, "GET", m["method"])
	assert.EqualValues(t, 200, m["status"])
	assert.InDelta(t, 0.05, m["duration"], 0.001)
}

// --- Level filtering ---

func TestLogger_LevelFiltering(t *testing.T) {
	var buf bytes.Buffer
	l := NewLogger(Config{
		Level:  observability.LevelInfo,
		Output: &buf,
	})

	l.Debug(context.Background(), "should not appear")
	l.Info(context.Background(), "should appear")

	lines := parseLines(t, &buf)
	require.Len(t, lines, 1)
	assert.Equal(t, "should appear", lines[0]["message"])
}

// --- New with zerolog.Logger ---

func TestNew_WithZerologLogger(t *testing.T) {
	var buf bytes.Buffer
	zl := zerolog.New(&buf).Level(zerolog.DebugLevel)
	l := New(zl)

	l.Info(context.Background(), "direct zerolog")

	m := parseLine(t, &buf)
	assert.Equal(t, "info", m["level"])
	assert.Equal(t, "direct zerolog", m["message"])
}

// --- applyField ---

func TestApplyField_AllTypes(t *testing.T) {
	fields := []observability.Field{
		observability.String("k", "v"),
		observability.Int("k", 1),
		observability.Int64("k", 2),
		observability.Float64("k", 3.0),
		observability.Bool("k", true),
		observability.Err(errors.New("e")),
		observability.Duration("k", time.Second),
		observability.Any("k", []int{1, 2}),
	}

	for _, f := range fields {
		// Should not panic
		var buf bytes.Buffer
		zl := zerolog.New(&buf)
		e := zl.Info()
		e = applyField(e, f)
		e.Msg("ok")
	}
}

// --- toZerologLevel ---

func TestToZerologLevel(t *testing.T) {
	assert.Equal(t, zerolog.DebugLevel, toZerologLevel(observability.LevelDebug))
	assert.Equal(t, zerolog.InfoLevel, toZerologLevel(observability.LevelInfo))
	assert.Equal(t, zerolog.WarnLevel, toZerologLevel(observability.LevelWarn))
	assert.Equal(t, zerolog.ErrorLevel, toZerologLevel(observability.LevelError))
}

// TestFatalExits проверяет, что Fatal пишет запись и завершает процесс
// с кодом 1. Тест перезапускает собственный бинарь в подпроцессе.
func TestFatalExits(t *testing.T) {
	if os.Getenv("TEST_FATAL_EXITS") == "1" {
		l := NewLogger(Config{Level: observability.LevelDebug, Output: os.Stderr})
		l.Fatal(context.Background(), "fatal message", observability.String("key", "value"))
		return // недостижимо: Fatal вызывает os.Exit(1)
	}

	cmd := exec.Command(os.Args[0], "-test.run=TestFatalExits$")
	cmd.Env = append(os.Environ(), "TEST_FATAL_EXITS=1")
	out, err := cmd.CombinedOutput()

	var exitErr *exec.ExitError
	require.ErrorAs(t, err, &exitErr, "процесс должен завершиться с ненулевым кодом, вывод: %s", out)
	assert.Equal(t, 1, exitErr.ExitCode())
	assert.Contains(t, string(out), `"fatal message"`)
	assert.Contains(t, string(out), `"key":"value"`)
}

func TestFatalfExits(t *testing.T) {
	if os.Getenv("TEST_FATALF_EXITS") == "1" {
		l := NewLogger(Config{Level: observability.LevelDebug, Output: os.Stderr})
		l.Fatalf(context.Background(), "fatal %s", "formatted")
		return // недостижимо: Fatalf вызывает os.Exit(1)
	}

	cmd := exec.Command(os.Args[0], "-test.run=TestFatalfExits$")
	cmd.Env = append(os.Environ(), "TEST_FATALF_EXITS=1")
	out, err := cmd.CombinedOutput()

	var exitErr *exec.ExitError
	require.ErrorAs(t, err, &exitErr, "процесс должен завершиться с ненулевым кодом, вывод: %s", out)
	assert.Equal(t, 1, exitErr.ExitCode())
	assert.Contains(t, string(out), `"fatal formatted"`)
}
