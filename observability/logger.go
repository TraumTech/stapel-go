package observability

import (
	"context"
	"fmt"
	"strings"
)

// Level определяет уровень логирования.
type Level int

const (
	LevelDebug Level = iota
	LevelInfo
	LevelWarn
	LevelError
)

// UnmarshalText реализует encoding.TextUnmarshaler для Level.
// Принимает значения: DEBUG, INFO, WARN, ERROR (регистр не важен).
func (l *Level) UnmarshalText(text []byte) error {
	switch strings.ToUpper(string(text)) {
	case "DEBUG":
		*l = LevelDebug
	case "INFO":
		*l = LevelInfo
	case "WARN":
		*l = LevelWarn
	case "ERROR":
		*l = LevelError
	default:
		return fmt.Errorf("unknown log level: %q", text)
	}
	return nil
}

// LogEncoding определяет формат вывода логов.
type LogEncoding int

const (
	LogEncodingJSON  LogEncoding = iota // JSON (по умолчанию)
	LogEncodingPlain                    // человекочитаемый текст
)

// UnmarshalText реализует encoding.TextUnmarshaler для LogEncoding.
// Принимает значения: JSON, PLAIN (регистр не важен).
func (e *LogEncoding) UnmarshalText(text []byte) error {
	switch strings.ToUpper(string(text)) {
	case "JSON":
		*e = LogEncodingJSON
	case "PLAIN":
		*e = LogEncodingPlain
	default:
		return fmt.Errorf("unknown log encoding: %q", text)
	}
	return nil
}

// LogHook вызывается при каждом событии логирования.
// Возвращает дополнительные поля, которые будут добавлены к записи.
type LogHook interface {
	OnLog(ctx context.Context, level Level, msg string) []Field
}

// LogHookFunc — адаптер для использования функции в качестве LogHook.
type LogHookFunc func(ctx context.Context, level Level, msg string) []Field

func (f LogHookFunc) OnLog(ctx context.Context, level Level, msg string) []Field {
	return f(ctx, level, msg)
}

// Logger определяет интерфейс для структурированного логирования.
// Все методы принимают контекст для пропагации трассировки.
type Logger interface {
	Debug(ctx context.Context, msg string, fields ...Field)
	Debugf(ctx context.Context, format string, args ...any)

	Info(ctx context.Context, msg string, fields ...Field)
	Infof(ctx context.Context, format string, args ...any)

	Warn(ctx context.Context, msg string, fields ...Field)
	Warnf(ctx context.Context, format string, args ...any)

	Error(ctx context.Context, msg string, fields ...Field)
	Errorf(ctx context.Context, format string, args ...any)

	Fatal(ctx context.Context, msg string, fields ...Field)
	Fatalf(ctx context.Context, format string, args ...any)

	// Log логирует сообщение с указанным уровнем.
	Log(ctx context.Context, level Level, msg string, fields ...Field)
	// Logf логирует форматированное сообщение с указанным уровнем.
	Logf(ctx context.Context, level Level, format string, args ...any)
}

// enrichedLogger оборачивает Logger и добавляет поля к каждому вызову логирования.
type enrichedLogger struct {
	Logger
	fields []Field
}

func (l *enrichedLogger) Debug(ctx context.Context, msg string, fields ...Field) {
	l.Logger.Debug(ctx, msg, append(l.fields, fields...)...)
}

func (l *enrichedLogger) Debugf(ctx context.Context, format string, args ...any) {
	l.Logger.Debug(ctx, fmt.Sprintf(format, args...), l.fields...)
}

func (l *enrichedLogger) Info(ctx context.Context, msg string, fields ...Field) {
	l.Logger.Info(ctx, msg, append(l.fields, fields...)...)
}

func (l *enrichedLogger) Infof(ctx context.Context, format string, args ...any) {
	l.Logger.Info(ctx, fmt.Sprintf(format, args...), l.fields...)
}

func (l *enrichedLogger) Warn(ctx context.Context, msg string, fields ...Field) {
	l.Logger.Warn(ctx, msg, append(l.fields, fields...)...)
}

func (l *enrichedLogger) Warnf(ctx context.Context, format string, args ...any) {
	l.Logger.Warn(ctx, fmt.Sprintf(format, args...), l.fields...)
}

func (l *enrichedLogger) Error(ctx context.Context, msg string, fields ...Field) {
	l.Logger.Error(ctx, msg, append(l.fields, fields...)...)
}

func (l *enrichedLogger) Errorf(ctx context.Context, format string, args ...any) {
	l.Logger.Error(ctx, fmt.Sprintf(format, args...), l.fields...)
}

func (l *enrichedLogger) Fatal(ctx context.Context, msg string, fields ...Field) {
	l.Logger.Fatal(ctx, msg, append(l.fields, fields...)...)
}

func (l *enrichedLogger) Fatalf(ctx context.Context, format string, args ...any) {
	l.Logger.Fatal(ctx, fmt.Sprintf(format, args...), l.fields...)
}

func (l *enrichedLogger) Log(ctx context.Context, level Level, msg string, fields ...Field) {
	l.Logger.Log(ctx, level, msg, append(l.fields, fields...)...)
}

func (l *enrichedLogger) Logf(ctx context.Context, level Level, format string, args ...any) {
	l.Logger.Log(ctx, level, fmt.Sprintf(format, args...), l.fields...)
}

func withLoggerField(l Logger, f Field) *enrichedLogger {
	if el, ok := l.(*enrichedLogger); ok {
		fields := make([]Field, len(el.fields), len(el.fields)+1)
		copy(fields, el.fields)
		return &enrichedLogger{Logger: el.Logger, fields: append(fields, f)}
	}
	return &enrichedLogger{Logger: l, fields: []Field{f}}
}

func withLoggerFields(l Logger, extra []Field) *enrichedLogger {
	if el, ok := l.(*enrichedLogger); ok {
		fields := make([]Field, len(el.fields), len(el.fields)+len(extra))
		copy(fields, el.fields)
		return &enrichedLogger{Logger: el.Logger, fields: append(fields, extra...)}
	}
	return &enrichedLogger{Logger: l, fields: extra}
}
