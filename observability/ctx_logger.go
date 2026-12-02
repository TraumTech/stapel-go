package observability

import (
	"context"
	"fmt"
)

// ctxLogger оборачивает Logger и автоматически обогащает вызовы логирования
// полями, извлечёнными из контекста (trace_id и т.д.).
type ctxLogger struct {
	Logger
	extractor TraceContextExtractor
}

func newCtxLogger(l Logger, extractor TraceContextExtractor) *ctxLogger {
	return &ctxLogger{Logger: l, extractor: extractor}
}

func (l *ctxLogger) Debug(ctx context.Context, msg string, fields ...Field) {
	l.Logger.Debug(ctx, msg, append(l.ctxFields(ctx), fields...)...)
}

func (l *ctxLogger) Debugf(ctx context.Context, format string, args ...any) {
	l.Logger.Debug(ctx, fmt.Sprintf(format, args...), l.ctxFields(ctx)...)
}

func (l *ctxLogger) Info(ctx context.Context, msg string, fields ...Field) {
	l.Logger.Info(ctx, msg, append(l.ctxFields(ctx), fields...)...)
}

func (l *ctxLogger) Infof(ctx context.Context, format string, args ...any) {
	l.Logger.Info(ctx, fmt.Sprintf(format, args...), l.ctxFields(ctx)...)
}

func (l *ctxLogger) Warn(ctx context.Context, msg string, fields ...Field) {
	l.Logger.Warn(ctx, msg, append(l.ctxFields(ctx), fields...)...)
}

func (l *ctxLogger) Warnf(ctx context.Context, format string, args ...any) {
	l.Logger.Warn(ctx, fmt.Sprintf(format, args...), l.ctxFields(ctx)...)
}

func (l *ctxLogger) Error(ctx context.Context, msg string, fields ...Field) {
	l.Logger.Error(ctx, msg, append(l.ctxFields(ctx), fields...)...)
}

func (l *ctxLogger) Errorf(ctx context.Context, format string, args ...any) {
	l.Logger.Error(ctx, fmt.Sprintf(format, args...), l.ctxFields(ctx)...)
}

func (l *ctxLogger) Fatal(ctx context.Context, msg string, fields ...Field) {
	l.Logger.Fatal(ctx, msg, append(l.ctxFields(ctx), fields...)...)
}

func (l *ctxLogger) Fatalf(ctx context.Context, format string, args ...any) {
	l.Logger.Fatal(ctx, fmt.Sprintf(format, args...), l.ctxFields(ctx)...)
}

func (l *ctxLogger) Log(ctx context.Context, level Level, msg string, fields ...Field) {
	l.Logger.Log(ctx, level, msg, append(l.ctxFields(ctx), fields...)...)
}

func (l *ctxLogger) Logf(ctx context.Context, level Level, format string, args ...any) {
	l.Logger.Log(ctx, level, fmt.Sprintf(format, args...), l.ctxFields(ctx)...)
}

func (l *ctxLogger) ctxFields(ctx context.Context) []Field {
	var fields []Field
	if l.extractor != nil {
		traceID, spanID := l.extractor(ctx)
		if traceID != "" {
			fields = append(fields, String("trace_id", traceID))
			if spanID != "" {
				fields = append(fields, String("span_id", spanID))
			}
		}
	}
	return fields
}
