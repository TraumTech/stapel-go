package observability

import (
	"context"
	"sync/atomic"
)

// ContextEnricher обогащает контекст в начале обработки входящего запроса
// (HTTP-запрос, gRPC-вызов). Должен возвращать производный контекст и быть
// идемпотентным: middleware могут вызывать цепочку повторно для одного запроса.
type ContextEnricher func(ctx context.Context) context.Context

// contextEnrichers хранится атомарно: регистрация выполняется при инициализации
// (редко), а EnrichRequestContext вызывается middleware на hot path конкурентно.
var contextEnrichers atomic.Pointer[[]ContextEnricher]

// RegisterContextEnricher добавляет enricher в глобальную цепочку, применяемую
// серверными middleware (observabilityhttp, observabilitygrpc) к контексту
// каждого входящего запроса. Используется SDK-модулями для request-scoped
// состояния без зависимости транспортных модулей от их библиотек — например,
// observabilitysentry клонирует Sentry Hub на каждый запрос.
// Зарегистрированные enricher'ы вызываются в порядке регистрации. Потокобезопасен.
func RegisterContextEnricher(fn ContextEnricher) {
	for {
		old := contextEnrichers.Load()
		var chain []ContextEnricher
		if old != nil {
			chain = append(chain, *old...)
		}
		chain = append(chain, fn)
		if contextEnrichers.CompareAndSwap(old, &chain) {
			return
		}
	}
}

// EnrichRequestContext применяет к контексту все зарегистрированные
// ContextEnricher'ы. Вызывается серверными middleware в начале обработки
// запроса. Без зарегистрированных enricher'ов возвращает ctx как есть,
// без накладных расходов. Потокобезопасен.
func EnrichRequestContext(ctx context.Context) context.Context {
	chain := contextEnrichers.Load()
	if chain == nil {
		return ctx
	}
	for _, fn := range *chain {
		ctx = fn(ctx)
	}
	return ctx
}
