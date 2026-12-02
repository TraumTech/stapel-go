package observabilityriver

import (
	"context"
	"encoding/json"

	"github.com/TraumTech/stapel-go/observability"
)

// traceMetadataKey — ключ внутри JSON-метаданных задачи, под которым хранится
// trace-контекст (карта заголовков пропагатора). Префикс выбран так, чтобы не
// пересекаться с прикладными метаданными.
const traceMetadataKey = "__observability_trace"

// mapCarrier — observability.TextMapCarrier поверх обычной карты. Используется
// как промежуточное хранилище между Propagator'ом и JSON-метаданными задачи.
type mapCarrier struct {
	m map[string]string
}

func newMapCarrier() *mapCarrier {
	return &mapCarrier{m: make(map[string]string)}
}

func (c *mapCarrier) Get(key string) string { return c.m[key] }
func (c *mapCarrier) Set(key, value string) { c.m[key] = value }

func (c *mapCarrier) Keys() []string {
	keys := make([]string, 0, len(c.m))
	for k := range c.m {
		keys = append(keys, k)
	}
	return keys
}

// Compile-time check: mapCarrier implements observability.TextMapCarrier.
var _ observability.TextMapCarrier = (*mapCarrier)(nil)

// injectTrace внедряет trace-контекст из ctx в JSON-метаданные задачи и
// возвращает обновлённые метаданные. Если пропагатор ничего не записал
// (no-op пропагатор по умолчанию), метаданные возвращаются без изменений.
// При невалидном JSON в исходных метаданных они сохраняются как есть.
func injectTrace(ctx context.Context, metadata []byte) []byte {
	carrier := newMapCarrier()
	observability.GetPropagator().Inject(ctx, carrier)
	if len(carrier.m) == 0 {
		return metadata
	}

	obj := make(map[string]json.RawMessage)
	if len(metadata) > 0 {
		if err := json.Unmarshal(metadata, &obj); err != nil {
			return metadata
		}
	}

	traceJSON, err := json.Marshal(carrier.m)
	if err != nil {
		return metadata
	}
	obj[traceMetadataKey] = traceJSON

	out, err := json.Marshal(obj)
	if err != nil {
		return metadata
	}
	return out
}

// extractTrace извлекает trace-контекст из JSON-метаданных задачи и возвращает
// обогащённый им контекст. При отсутствии ключа или невалидном JSON возвращает
// ctx без изменений.
func extractTrace(ctx context.Context, metadata []byte) context.Context {
	if len(metadata) == 0 {
		return ctx
	}

	obj := make(map[string]json.RawMessage)
	if err := json.Unmarshal(metadata, &obj); err != nil {
		return ctx
	}
	raw, ok := obj[traceMetadataKey]
	if !ok {
		return ctx
	}

	m := make(map[string]string)
	if err := json.Unmarshal(raw, &m); err != nil {
		return ctx
	}

	return observability.GetPropagator().Extract(ctx, &mapCarrier{m: m})
}
