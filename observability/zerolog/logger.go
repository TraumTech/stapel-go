package observabilityzerolog

import (
	"context"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/rs/zerolog"

	"github.com/TraumTech/stapel-go/observability"
)

// Config конфигурирует создание логгера.
type Config struct {
	// Level задаёт минимальный уровень логирования. По умолчанию LevelInfo.
	Level observability.Level
	// Encoding задаёт формат вывода. По умолчанию JSON.
	Encoding observability.LogEncoding
	// Output задаёт writer для вывода логов. По умолчанию os.Stderr.
	Output io.Writer
}

// Logger адаптирует zerolog к интерфейсу observability.Logger.
type Logger struct {
	zl zerolog.Logger
}

// NewLogger создаёт Logger с указанной конфигурацией.
func NewLogger(cfg Config) *Logger {
	if cfg.Output == nil {
		cfg.Output = os.Stderr
	}

	var w io.Writer = cfg.Output
	if cfg.Encoding == observability.LogEncodingPlain {
		w = zerolog.ConsoleWriter{Out: cfg.Output, TimeFormat: time.RFC3339}
	}

	zl := zerolog.New(w).
		Level(toZerologLevel(cfg.Level)).
		With().Timestamp().
		Logger()

	return &Logger{zl: zl}
}

// New оборачивает существующий экземпляр zerolog.Logger.
func New(zl zerolog.Logger) *Logger {
	return &Logger{zl: zl}
}

func (l *Logger) Debug(ctx context.Context, msg string, fields ...observability.Field) {
	l.logMsg(ctx, zerolog.DebugLevel, msg, fields)
}

func (l *Logger) Debugf(ctx context.Context, format string, args ...any) {
	l.logMsgf(ctx, zerolog.DebugLevel, format, args...)
}

func (l *Logger) Info(ctx context.Context, msg string, fields ...observability.Field) {
	l.logMsg(ctx, zerolog.InfoLevel, msg, fields)
}

func (l *Logger) Infof(ctx context.Context, format string, args ...any) {
	l.logMsgf(ctx, zerolog.InfoLevel, format, args...)
}

func (l *Logger) Warn(ctx context.Context, msg string, fields ...observability.Field) {
	l.logMsg(ctx, zerolog.WarnLevel, msg, fields)
}

func (l *Logger) Warnf(ctx context.Context, format string, args ...any) {
	l.logMsgf(ctx, zerolog.WarnLevel, format, args...)
}

func (l *Logger) Error(ctx context.Context, msg string, fields ...observability.Field) {
	l.logMsg(ctx, zerolog.ErrorLevel, msg, fields)
}

func (l *Logger) Errorf(ctx context.Context, format string, args ...any) {
	l.logMsgf(ctx, zerolog.ErrorLevel, format, args...)
}

// Fatal логирует сообщение и завершает процесс через os.Exit(1).
func (l *Logger) Fatal(ctx context.Context, msg string, fields ...observability.Field) {
	logEvent(ctx, l.zl.Fatal(), msg, fields)
}

// Fatalf логирует форматированное сообщение и завершает процесс через os.Exit(1).
func (l *Logger) Fatalf(ctx context.Context, format string, args ...any) {
	l.zl.Fatal().Ctx(ctx).Msgf(format, args...)
}

func (l *Logger) Log(ctx context.Context, level observability.Level, msg string, fields ...observability.Field) {
	l.logMsg(ctx, toZerologLevel(level), msg, fields)
}

func (l *Logger) Logf(ctx context.Context, level observability.Level, format string, args ...any) {
	l.logMsgf(ctx, toZerologLevel(level), format, args...)
}

func (l *Logger) logMsg(ctx context.Context, level zerolog.Level, msg string, fields []observability.Field) {
	logEvent(ctx, l.zl.WithLevel(level), msg, fields)
}

func logEvent(ctx context.Context, e *zerolog.Event, msg string, fields []observability.Field) {
	e = e.Ctx(ctx)
	for _, f := range fields {
		e = applyField(e, f)
	}
	e.Msg(msg)
}

func (l *Logger) logMsgf(ctx context.Context, level zerolog.Level, format string, args ...any) {
	l.zl.WithLevel(level).Ctx(ctx).Msgf(format, args...)
}

func applyField(e *zerolog.Event, f observability.Field) *zerolog.Event {
	switch v := f.Value().(type) {
	case string:
		return e.Str(f.Key(), v)
	case int:
		return e.Int(f.Key(), v)
	case int64:
		return e.Int64(f.Key(), v)
	case float64:
		return e.Float64(f.Key(), v)
	case bool:
		return e.Bool(f.Key(), v)
	case error:
		return e.Err(v)
	case time.Duration:
		return e.Dur(f.Key(), v)
	default:
		return e.Str(f.Key(), fmt.Sprint(v))
	}
}

func toZerologLevel(level observability.Level) zerolog.Level {
	switch level {
	case observability.LevelDebug:
		return zerolog.DebugLevel
	case observability.LevelWarn:
		return zerolog.WarnLevel
	case observability.LevelError:
		return zerolog.ErrorLevel
	default:
		return zerolog.InfoLevel
	}
}
