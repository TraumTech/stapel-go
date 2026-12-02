package observability

import (
	"context"
	"fmt"
)

// WithLogHook оборачивает Logger, добавляя хук, который вызывается при каждом событии логирования.
// При повторном вызове хуки накапливаются без вложенных обёрток.
func WithLogHook(l Logger, hook LogHook) Logger {
	if hl, ok := l.(*hookLogger); ok {
		hooks := make([]LogHook, len(hl.hooks), len(hl.hooks)+1)
		copy(hooks, hl.hooks)
		return &hookLogger{Logger: hl.Logger, hooks: append(hooks, hook)}
	}
	return &hookLogger{Logger: l, hooks: []LogHook{hook}}
}

type hookLogger struct {
	Logger
	hooks []LogHook
}

func (l *hookLogger) hookFields(ctx context.Context, level Level, msg string) []Field {
	var extra []Field
	for _, h := range l.hooks {
		extra = append(extra, h.OnLog(ctx, level, msg)...)
	}
	return extra
}

func (l *hookLogger) Debug(ctx context.Context, msg string, fields ...Field) {
	l.Logger.Debug(ctx, msg, append(fields, l.hookFields(ctx, LevelDebug, msg)...)...)
}

func (l *hookLogger) Debugf(ctx context.Context, format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	l.Logger.Debug(ctx, msg, l.hookFields(ctx, LevelDebug, msg)...)
}

func (l *hookLogger) Info(ctx context.Context, msg string, fields ...Field) {
	l.Logger.Info(ctx, msg, append(fields, l.hookFields(ctx, LevelInfo, msg)...)...)
}

func (l *hookLogger) Infof(ctx context.Context, format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	l.Logger.Info(ctx, msg, l.hookFields(ctx, LevelInfo, msg)...)
}

func (l *hookLogger) Warn(ctx context.Context, msg string, fields ...Field) {
	l.Logger.Warn(ctx, msg, append(fields, l.hookFields(ctx, LevelWarn, msg)...)...)
}

func (l *hookLogger) Warnf(ctx context.Context, format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	l.Logger.Warn(ctx, msg, l.hookFields(ctx, LevelWarn, msg)...)
}

func (l *hookLogger) Error(ctx context.Context, msg string, fields ...Field) {
	l.Logger.Error(ctx, msg, append(fields, l.hookFields(ctx, LevelError, msg)...)...)
}

func (l *hookLogger) Errorf(ctx context.Context, format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	l.Logger.Error(ctx, msg, l.hookFields(ctx, LevelError, msg)...)
}

func (l *hookLogger) Fatal(ctx context.Context, msg string, fields ...Field) {
	l.Logger.Fatal(ctx, msg, append(fields, l.hookFields(ctx, LevelError, msg)...)...)
}

func (l *hookLogger) Fatalf(ctx context.Context, format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	l.Logger.Fatal(ctx, msg, l.hookFields(ctx, LevelError, msg)...)
}

func (l *hookLogger) Log(ctx context.Context, level Level, msg string, fields ...Field) {
	l.Logger.Log(ctx, level, msg, append(fields, l.hookFields(ctx, level, msg)...)...)
}

func (l *hookLogger) Logf(ctx context.Context, level Level, format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	l.Logger.Log(ctx, level, msg, l.hookFields(ctx, level, msg)...)
}
