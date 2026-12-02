package observabilitysentry

import (
	"context"
	"sync"
	"time"

	"github.com/getsentry/sentry-go"

	"github.com/TraumTech/stapel-go/observability"
)

// Config конфигурирует глобальный Sentry-клиент.
type Config struct {
	// DSN — адрес проекта Sentry. При пустом значении sentry-go инициализирует
	// клиент без транспорта (события никуда не отправляются), а декоратор
	// WrapLogger работает как pass-through.
	DSN string
	// Environment — окружение деплоя (production, staging и т.д.).
	Environment string
	// Release — версия приложения для release tracking в Sentry
	// (события группируются по релизам, regression-детект). Опционально.
	// При использовании stapelobservability заполняется из WithAppVersion.
	Release string
}

// registerEnricherOnce защищает от повторной регистрации enricher'а
// при многократном вызове Init (например, в тестах).
var registerEnricherOnce sync.Once

// Init инициализирует глобальный Sentry-клиент и возвращает функцию flush для
// graceful shutdown: она дожидается отправки буфера событий. Функцию удобно
// передавать в observability.WithLifecycle как часть closeFn.
//
// При непустом DSN дополнительно регистрируется observability.ContextEnricher,
// который клонирует Sentry Hub на каждый входящий запрос (через middleware
// observabilityhttp/observabilitygrpc). Благодаря этому breadcrumbs
// конкурентных запросов не смешиваются: каждое событие уносит в Sentry только
// хлебные крошки своего запроса.
func Init(cfg Config) (flush func(context.Context) error, err error) {
	if err := sentry.Init(sentry.ClientOptions{
		Dsn:         cfg.DSN,
		Environment: cfg.Environment,
		Release:     cfg.Release,
	}); err != nil {
		return nil, err
	}

	if cfg.DSN != "" {
		registerEnricherOnce.Do(func() {
			observability.RegisterContextEnricher(perRequestHub)
		})
	}

	return func(ctx context.Context) error {
		timeout := defaultFlushTimeout
		if deadline, ok := ctx.Deadline(); ok {
			if d := time.Until(deadline); d > 0 && d < timeout {
				timeout = d
			}
		}
		sentry.Flush(timeout)
		return nil
	}, nil
}

// perRequestHub — observability.ContextEnricher, выдающий каждому входящему
// запросу собственный клон Sentry Hub. Идемпотентен: если hub уже есть в
// контексте (повторный вызов цепочки middleware), контекст не меняется.
func perRequestHub(ctx context.Context) context.Context {
	if sentry.GetHubFromContext(ctx) != nil {
		return ctx
	}
	return sentry.SetHubOnContext(ctx, sentry.CurrentHub().Clone())
}
