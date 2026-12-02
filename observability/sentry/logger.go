package observabilitysentry

import (
	"context"
	"fmt"
	"time"

	"github.com/getsentry/sentry-go"

	"github.com/TraumTech/stapel-go/observability"
)

// sentryLogger декорирует observability.Logger, отправляя ошибки и хлебные
// крошки в Sentry. Сам факт логирования делегируется внутреннему логгеру без
// изменений.
type sentryLogger struct {
	inner           observability.Logger
	captureLevel    observability.Level
	breadcrumbLevel observability.Level
	flushTimeout    time.Duration
}

// WrapLogger оборачивает logger декоратором, который на каждое событие
// логирования уровня >= CaptureLevel отправляет событие в Sentry, а на уровне
// от BreadcrumbLevel до CaptureLevel добавляет breadcrumb.
//
// Декоратор должен стоять самым внутренним в цепочке логгеров, чтобы видеть все
// обогащённые поля (service, environment, trace_id и т.д.) и объект ошибки.
func WrapLogger(logger observability.Logger, opts ...Option) observability.Logger {
	o := resolveOptions(opts)
	return &sentryLogger{
		inner:           logger,
		captureLevel:    o.captureLevel,
		breadcrumbLevel: o.breadcrumbLevel,
		flushTimeout:    o.flushTimeout,
	}
}

func (l *sentryLogger) Debug(ctx context.Context, msg string, fields ...observability.Field) {
	l.report(ctx, observability.LevelDebug, msg, fields)
	l.inner.Debug(ctx, msg, fields...)
}

func (l *sentryLogger) Debugf(ctx context.Context, format string, args ...any) {
	if l.shouldReport(observability.LevelDebug) {
		l.report(ctx, observability.LevelDebug, fmt.Sprintf(format, args...), nil)
	}
	l.inner.Debugf(ctx, format, args...)
}

func (l *sentryLogger) Info(ctx context.Context, msg string, fields ...observability.Field) {
	l.report(ctx, observability.LevelInfo, msg, fields)
	l.inner.Info(ctx, msg, fields...)
}

func (l *sentryLogger) Infof(ctx context.Context, format string, args ...any) {
	if l.shouldReport(observability.LevelInfo) {
		l.report(ctx, observability.LevelInfo, fmt.Sprintf(format, args...), nil)
	}
	l.inner.Infof(ctx, format, args...)
}

func (l *sentryLogger) Warn(ctx context.Context, msg string, fields ...observability.Field) {
	l.report(ctx, observability.LevelWarn, msg, fields)
	l.inner.Warn(ctx, msg, fields...)
}

func (l *sentryLogger) Warnf(ctx context.Context, format string, args ...any) {
	if l.shouldReport(observability.LevelWarn) {
		l.report(ctx, observability.LevelWarn, fmt.Sprintf(format, args...), nil)
	}
	l.inner.Warnf(ctx, format, args...)
}

func (l *sentryLogger) Error(ctx context.Context, msg string, fields ...observability.Field) {
	l.report(ctx, observability.LevelError, msg, fields)
	l.inner.Error(ctx, msg, fields...)
}

func (l *sentryLogger) Errorf(ctx context.Context, format string, args ...any) {
	if l.shouldReport(observability.LevelError) {
		l.report(ctx, observability.LevelError, fmt.Sprintf(format, args...), nil)
	}
	l.inner.Errorf(ctx, format, args...)
}

// Fatal отправляет событие как fatal и дожидается flush ДО делегирования
// внутреннему логгеру, который обычно завершает процесс через os.Exit.
func (l *sentryLogger) Fatal(ctx context.Context, msg string, fields ...observability.Field) {
	l.reportFatal(ctx, msg, fields)
	l.inner.Fatal(ctx, msg, fields...)
}

func (l *sentryLogger) Fatalf(ctx context.Context, format string, args ...any) {
	l.reportFatal(ctx, fmt.Sprintf(format, args...), nil)
	l.inner.Fatalf(ctx, format, args...)
}

func (l *sentryLogger) Log(ctx context.Context, level observability.Level, msg string, fields ...observability.Field) {
	l.report(ctx, level, msg, fields)
	l.inner.Log(ctx, level, msg, fields...)
}

func (l *sentryLogger) Logf(ctx context.Context, level observability.Level, format string, args ...any) {
	if l.shouldReport(level) {
		l.report(ctx, level, fmt.Sprintf(format, args...), nil)
	}
	l.inner.Logf(ctx, level, format, args...)
}

// shouldReport сообщает, влияет ли уровень на Sentry (событие или breadcrumb).
// Используется, чтобы не форматировать сообщение в *f-методах впустую.
func (l *sentryLogger) shouldReport(level observability.Level) bool {
	return level >= l.breadcrumbLevel
}

// report отправляет событие в Sentry либо добавляет breadcrumb в зависимости от
// уровня. Ничего не делает, если уровень ниже BreadcrumbLevel или Sentry не
// инициализирован.
func (l *sentryLogger) report(ctx context.Context, level observability.Level, msg string, fields []observability.Field) {
	if !l.shouldReport(level) {
		return
	}
	hub := hubFromContext(ctx)
	if hub.Client() == nil {
		return
	}

	if level >= l.captureLevel {
		l.capture(hub, toSentryLevel(level), msg, fields)
		return
	}

	hub.AddBreadcrumb(&sentry.Breadcrumb{
		Message: msg,
		Level:   toSentryLevel(level),
		Data:    fieldsToData(fields),
	}, nil)
}

// reportFatal отправляет fatal-событие и дожидается flush. Вызывается до того,
// как внутренний логгер завершит процесс.
func (l *sentryLogger) reportFatal(ctx context.Context, msg string, fields []observability.Field) {
	hub := hubFromContext(ctx)
	if hub.Client() == nil {
		return
	}
	l.capture(hub, sentry.LevelFatal, msg, fields)
	hub.Flush(l.flushTimeout)
}

// capture отправляет событие в Sentry: CaptureException при наличии error в
// полях, иначе CaptureMessage. Остальные поля раскладываются по scope.
func (l *sentryLogger) capture(hub *sentry.Hub, level sentry.Level, msg string, fields []observability.Field) {
	hub.WithScope(func(scope *sentry.Scope) {
		scope.SetLevel(level)
		applyFields(scope, fields)
		if err := errorFromFields(fields); err != nil {
			hub.CaptureException(err)
			return
		}
		hub.CaptureMessage(msg)
	})
}

// hubFromContext берёт Hub из контекста (per-request scope) с фолбэком на
// глобальный CurrentHub.
func hubFromContext(ctx context.Context) *sentry.Hub {
	if hub := sentry.GetHubFromContext(ctx); hub != nil {
		return hub
	}
	return sentry.CurrentHub()
}

// Compile-time check: sentryLogger реализует observability.Logger.
var _ observability.Logger = (*sentryLogger)(nil)
