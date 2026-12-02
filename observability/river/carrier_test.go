package observabilityriver

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/TraumTech/stapel-go/observability"
)

// fakePropagator переносит одно строковое значение через ключ traceparent:
// Inject берёт его из контекста, Extract кладёт обратно. Этого достаточно,
// чтобы проверить сквозную пропагацию через метаданные задачи.
type fakePropagator struct{}

const fakeTraceKey = "traceparent"

type traceCtxKey struct{}

func (fakePropagator) Inject(ctx context.Context, c observability.TextMapCarrier) {
	if v, ok := ctx.Value(traceCtxKey{}).(string); ok && v != "" {
		c.Set(fakeTraceKey, v)
	}
}

func (fakePropagator) Extract(ctx context.Context, c observability.TextMapCarrier) context.Context {
	if v := c.Get(fakeTraceKey); v != "" {
		return context.WithValue(ctx, traceCtxKey{}, v)
	}
	return ctx
}

// emptyPropagator — no-op пропагатор для сброса глобального состояния между тестами.
type emptyPropagator struct{}

func (emptyPropagator) Inject(context.Context, observability.TextMapCarrier) {}
func (emptyPropagator) Extract(ctx context.Context, _ observability.TextMapCarrier) context.Context {
	return ctx
}

// usePropagator устанавливает пропагатор и восстанавливает no-op после теста.
func usePropagator(t *testing.T, p observability.Propagator) {
	t.Helper()
	observability.SetPropagator(p)
	t.Cleanup(func() { observability.SetPropagator(emptyPropagator{}) })
}

func TestInjectExtractRoundTrip(t *testing.T) {
	usePropagator(t, fakePropagator{})

	ctx := context.WithValue(context.Background(), traceCtxKey{}, "trace-xyz")
	metadata := injectTrace(ctx, nil)

	// Метаданные содержат trace-контекст под зарезервированным ключом.
	var obj map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(metadata, &obj))
	require.Contains(t, obj, traceMetadataKey)

	// Извлечение из «чистого» контекста восстанавливает значение.
	got := extractTrace(context.Background(), metadata)
	assert.Equal(t, "trace-xyz", got.Value(traceCtxKey{}))
}

func TestInjectNoopPropagatorLeavesMetadataUnchanged(t *testing.T) {
	usePropagator(t, emptyPropagator{})

	assert.Nil(t, injectTrace(context.Background(), nil))

	orig := []byte(`{"foo":"bar"}`)
	assert.Equal(t, orig, injectTrace(context.Background(), orig))
}

func TestInjectPreservesExistingMetadata(t *testing.T) {
	usePropagator(t, fakePropagator{})

	ctx := context.WithValue(context.Background(), traceCtxKey{}, "trace-1")
	metadata := injectTrace(ctx, []byte(`{"foo":"bar"}`))

	var obj map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(metadata, &obj))
	assert.Contains(t, obj, "foo")
	assert.Contains(t, obj, traceMetadataKey)
}

func TestInjectInvalidMetadataUnchanged(t *testing.T) {
	usePropagator(t, fakePropagator{})

	ctx := context.WithValue(context.Background(), traceCtxKey{}, "trace-1")
	bad := []byte(`{not json`)
	assert.Equal(t, bad, injectTrace(ctx, bad))
}

func TestExtractWithoutTraceKey(t *testing.T) {
	usePropagator(t, fakePropagator{})

	ctx := context.Background()
	// Нет ключа — контекст возвращается как есть.
	assert.Equal(t, ctx, extractTrace(ctx, []byte(`{"foo":"bar"}`)))
	// Пустые/битые метаданные не приводят к панике.
	assert.Equal(t, ctx, extractTrace(ctx, nil))
	assert.Equal(t, ctx, extractTrace(ctx, []byte(`{bad`)))
}
