package apitest

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/TraumTech/stapel-go/observability"
)

var _ observability.Observer = (*Observer)(nil)

func TestObserver_RecordsLogs(t *testing.T) {
	obs := NewObserver()

	obs.Info(context.Background(), "hello", observability.String("k", "v"))

	require.Len(t, obs.Logger.Entries, 1)
	entry := obs.Logger.Entries[0]
	assert.Equal(t, "info", entry.Level)
	assert.Equal(t, "hello", entry.Msg)

	// Логгер настоящего Observer обогащает записи service/environment.
	fields := map[string]any{}
	for _, f := range entry.Fields {
		fields[f.Key()] = f.Value()
	}
	assert.Equal(t, "v", fields["k"])
	assert.Equal(t, "test-service", fields["service"])
	assert.Equal(t, "test", fields["environment"])
}

func TestObserver_RecordsSpansAndMetrics(t *testing.T) {
	obs := NewObserver()

	_, span := obs.Start(context.Background(), "op")
	span.End()
	obs.Counter("requests_total").Inc(context.Background())

	require.Len(t, obs.Tracer.Spans, 1)
	assert.Equal(t, "op", obs.Tracer.Spans[0].Name)
	assert.True(t, obs.Tracer.Spans[0].Ended)

	require.NotNil(t, obs.Metrics.Counters["requests_total"])
	assert.Equal(t, 1, obs.Metrics.Counters["requests_total"].CallCount())
}

func TestObserver_DerivedObserverSharesMocks(t *testing.T) {
	obs := NewObserver()

	derived := obs.WithComponent("auth")
	derived.Error(context.Background(), "boom")

	require.Len(t, obs.Logger.Entries, 1, "производный Observer пишет в те же моки")
	assert.Equal(t, "error", obs.Logger.Entries[0].Level)
}

func TestObserver_ServiceNameAndEnvironment(t *testing.T) {
	obs := NewObserver()
	assert.Equal(t, "test-service", obs.ServiceName())
	assert.Equal(t, "test", obs.Environment())
}
