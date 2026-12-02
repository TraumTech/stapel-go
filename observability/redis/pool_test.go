package observabilityredis

import (
	"context"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/TraumTech/stapel-go/observability/apitest"
)

type fakeStatter struct {
	stats *redis.PoolStats
}

func (f *fakeStatter) PoolStats() *redis.PoolStats { return f.stats }

func TestPoolStatsReporter_ImmediateReport(t *testing.T) {
	stats := &redis.PoolStats{
		Hits:            10,
		Misses:          2,
		Timeouts:        1,
		WaitCount:       3,
		WaitDurationNs:  1_500_000_000, // 1.5s
		Unusable:        4,
		TotalConns:      8,
		IdleConns:       5,
		StaleConns:      6,
		PendingRequests: 7,
	}
	m := apitest.NewMetrics()

	r := NewPoolStatsReporter(&fakeStatter{stats: stats}, m, WithPoolStatsInterval(time.Hour))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		r.Run(ctx)
		close(done)
	}()
	// initial report happens synchronously inside Run before ticker; sleep just
	// enough for the goroutine to schedule.
	time.Sleep(20 * time.Millisecond)
	cancel()
	<-done

	want := map[string]float64{
		"redis_pool_hits":                  10,
		"redis_pool_misses":                2,
		"redis_pool_timeouts":              1,
		"redis_pool_wait_count":            3,
		"redis_pool_wait_duration_seconds": 1.5,
		"redis_pool_unusable":              4,
		"redis_pool_total_conns":           8,
		"redis_pool_idle_conns":            5,
		"redis_pool_stale_conns":           6,
		"redis_pool_pending_requests":      7,
	}
	for name, expected := range want {
		g := m.Gauges[name]
		require.NotNilf(t, g, "gauge %q not registered", name)
		require.GreaterOrEqualf(t, len(g.Calls), 1, "gauge %q has no Set calls", name)
		assert.Equalf(t, expected, g.Calls[0].Value, "gauge %q value", name)
	}
}

func TestPoolStatsReporter_NilStatsIgnored(t *testing.T) {
	m := apitest.NewMetrics()
	r := NewPoolStatsReporter(&fakeStatter{stats: nil}, m, WithPoolStatsInterval(time.Hour))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		r.Run(ctx)
		close(done)
	}()
	time.Sleep(20 * time.Millisecond)
	cancel()
	<-done

	// гейджи зарегистрированы, но Set ни разу не вызывался.
	for name, g := range m.Gauges {
		assert.Emptyf(t, g.Calls, "gauge %q should not receive Set when PoolStats() returns nil", name)
	}
}
