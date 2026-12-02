package observabilitysentry

import (
	"time"

	"github.com/TraumTech/stapel-go/observability"
)

// defaultFlushTimeout — таймаут на отправку буфера событий в Sentry при Fatal
// и при graceful shutdown.
const defaultFlushTimeout = 2 * time.Second

// Option конфигурирует декоратор логгера WrapLogger.
type Option func(*options)

type options struct {
	captureLevel    observability.Level
	breadcrumbLevel observability.Level
	flushTimeout    time.Duration
}

// WithCaptureLevel задаёт минимальный уровень лога, при котором событие
// отправляется в Sentry. По умолчанию LevelError.
func WithCaptureLevel(level observability.Level) Option {
	return func(o *options) {
		o.captureLevel = level
	}
}

// WithBreadcrumbLevel задаёт минимальный уровень лога, при котором запись
// добавляется в Sentry как breadcrumb (если уровень ниже CaptureLevel).
// По умолчанию LevelInfo.
func WithBreadcrumbLevel(level observability.Level) Option {
	return func(o *options) {
		o.breadcrumbLevel = level
	}
}

// WithFlushTimeout задаёт таймаут отправки буфера событий при Fatal-логах.
// По умолчанию 2s.
func WithFlushTimeout(d time.Duration) Option {
	return func(o *options) {
		o.flushTimeout = d
	}
}

func resolveOptions(opts []Option) options {
	o := options{
		captureLevel:    observability.LevelError,
		breadcrumbLevel: observability.LevelInfo,
		flushTimeout:    defaultFlushTimeout,
	}
	for _, opt := range opts {
		opt(&o)
	}
	return o
}
