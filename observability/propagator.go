package observability

import (
	"context"
	"sync/atomic"
)

// TextMapCarrier переносит key-value пары для пропагации trace context.
type TextMapCarrier interface {
	Get(key string) string
	Set(key, value string)
	Keys() []string
}

// Propagator внедряет и извлекает trace context из carrier'ов.
type Propagator interface {
	Extract(ctx context.Context, carrier TextMapCarrier) context.Context
	Inject(ctx context.Context, carrier TextMapCarrier)
}

// globalPropagator хранится атомарно: SetPropagator вызывается при инициализации
// Observer, а GetPropagator читается из middleware на hot path — возможно конкурентно.
var globalPropagator atomic.Pointer[Propagator]

// SetPropagator устанавливает глобальный Propagator.
// Вызывается автоматически при инициализации stapelobservability.
// Потокобезопасен.
func SetPropagator(p Propagator) {
	globalPropagator.Store(&p)
}

// GetPropagator возвращает глобальный Propagator.
// До первого SetPropagator возвращает no-op реализацию. Потокобезопасен.
func GetPropagator() Propagator {
	if p := globalPropagator.Load(); p != nil {
		return *p
	}
	return noopPropagator{}
}

type noopPropagator struct{}

func (noopPropagator) Extract(ctx context.Context, _ TextMapCarrier) context.Context { return ctx }
func (noopPropagator) Inject(_ context.Context, _ TextMapCarrier)                    {}
