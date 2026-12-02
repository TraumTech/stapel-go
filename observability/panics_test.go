package observability

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestControllerPanicsCounter(t *testing.T) {
	m := newRecMetrics()

	c := NewControllerPanicsCounter(m)
	RecordControllerPanic(context.Background(), c, "grpc", "/pkg.Service/Get")

	// Зарегистрирован под общим именем с лейблами component/method.
	require.Len(t, m.registrations, 1)
	reg := m.registrations[0]
	assert.Equal(t, "counter", reg.kind)
	assert.Equal(t, ControllerPanicsMetric, reg.name)
	assert.Equal(t, []string{LabelController, LabelMethod}, reg.cfg.Labels)

	// Инкремент проставляет controller и method.
	calls := m.counters[ControllerPanicsMetric].calls
	require.Len(t, calls, 1)
	assert.Equal(t, float64(1), calls[0].value)
	assert.Contains(t, calls[0].attrs, KeyValue{Key: "controller", Value: "grpc"})
	assert.Contains(t, calls[0].attrs, KeyValue{Key: "method", Value: "/pkg.Service/Get"})
}
