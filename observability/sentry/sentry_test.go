package observabilitysentry

import (
	"context"
	"testing"

	"github.com/getsentry/sentry-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/TraumTech/stapel-go/observability"
)

func TestInit_SetsRelease(t *testing.T) {
	flush, err := Init(Config{
		Environment: "test",
		Release:     "1.2.3",
	})
	require.NoError(t, err)
	require.NotNil(t, flush)

	client := sentry.CurrentHub().Client()
	require.NotNil(t, client)
	assert.Equal(t, "1.2.3", client.Options().Release)
	assert.Equal(t, "test", client.Options().Environment)
}

func TestInit_RegistersPerRequestHubEnricher(t *testing.T) {
	_, err := Init(Config{
		DSN:         "https://public@example.com/1",
		Environment: "test",
	})
	require.NoError(t, err)

	ctx := observability.EnrichRequestContext(context.Background())

	hub := sentry.GetHubFromContext(ctx)
	require.NotNil(t, hub, "enricher должен класть клон Hub в контекст запроса")
	assert.NotSame(t, sentry.CurrentHub(), hub, "hub запроса должен быть клоном, а не глобальным")

	// Идемпотентность: повторный прогон цепочки не подменяет hub.
	ctx2 := observability.EnrichRequestContext(ctx)
	assert.Same(t, hub, sentry.GetHubFromContext(ctx2))
}

func TestPerRequestHub_IsolatesBreadcrumbs(t *testing.T) {
	_, err := Init(Config{DSN: "https://public@example.com/1"})
	require.NoError(t, err)

	ctxA := observability.EnrichRequestContext(context.Background())
	ctxB := observability.EnrichRequestContext(context.Background())

	hubA := sentry.GetHubFromContext(ctxA)
	hubB := sentry.GetHubFromContext(ctxB)
	require.NotNil(t, hubA)
	require.NotNil(t, hubB)
	assert.NotSame(t, hubA, hubB, "у каждого запроса собственный hub")

	hubA.AddBreadcrumb(&sentry.Breadcrumb{Message: "from request A"}, nil)

	var captured *sentry.Event
	hubB.WithScope(func(scope *sentry.Scope) {
		event := &sentry.Event{Message: "error in B"}
		event = scope.ApplyToEvent(event, nil, hubB.Client())
		captured = event
	})
	require.NotNil(t, captured)
	for _, bc := range captured.Breadcrumbs {
		assert.NotEqual(t, "from request A", bc.Message,
			"breadcrumbs запроса A не должны попадать в события запроса B")
	}
}
