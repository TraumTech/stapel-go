package observability

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
)

type enricherTestKey string

func TestEnrichRequestContext_EmptyChain(t *testing.T) {
	ctx := context.Background()
	assert.Equal(t, ctx, EnrichRequestContext(ctx), "без enricher'ов контекст возвращается как есть")
}

func TestRegisterContextEnricher_AppliedInOrder(t *testing.T) {
	RegisterContextEnricher(func(ctx context.Context) context.Context {
		return context.WithValue(ctx, enricherTestKey("order"), "first")
	})
	RegisterContextEnricher(func(ctx context.Context) context.Context {
		prev, _ := ctx.Value(enricherTestKey("order")).(string)
		return context.WithValue(ctx, enricherTestKey("order"), prev+",second")
	})

	ctx := EnrichRequestContext(context.Background())
	assert.Equal(t, "first,second", ctx.Value(enricherTestKey("order")))
}

func TestRegisterContextEnricher_ConcurrentRegistration(t *testing.T) {
	const n = 16
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			RegisterContextEnricher(func(ctx context.Context) context.Context { return ctx })
		}()
	}
	wg.Wait()

	chain := contextEnrichers.Load()
	// CAS-цикл не должен терять конкурентные регистрации
	// (плюс enricher'ы из других тестов пакета).
	assert.GreaterOrEqual(t, len(*chain), n)
}
