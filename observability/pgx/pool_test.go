package observabilitypgx

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/TraumTech/stapel-go/observability/apitest"
)

// nilPool реализует PoolStatter и всегда отдаёт nil-снимок — так проверяем
// nil-guard в NewPoolStatsReporter без реального пула/БД.
type nilPool struct{}

func (nilPool) Stat() *pgxpool.Stat { return nil }

// fakeStat реализует poolStat фиксированными значениями. pgxpool.Stat
// нельзя сконструировать в тесте (поля неэкспортируемы), поэтому маппинг
// проверяем через этот fake.
type fakeStat struct {
	acquireCount         int64
	acquireDuration      time.Duration
	acquiredConns        int32
	canceledAcquireCount int64
	constructingConns    int32
	emptyAcquireCount    int64
	idleConns            int32
	maxConns             int32
	totalConns           int32
	newConnsCount        int64
	maxLifetimeDestroy   int64
	maxIdleDestroy       int64
}

func (s *fakeStat) AcquireCount() int64            { return s.acquireCount }
func (s *fakeStat) AcquireDuration() time.Duration { return s.acquireDuration }
func (s *fakeStat) AcquiredConns() int32           { return s.acquiredConns }
func (s *fakeStat) CanceledAcquireCount() int64    { return s.canceledAcquireCount }
func (s *fakeStat) ConstructingConns() int32       { return s.constructingConns }
func (s *fakeStat) EmptyAcquireCount() int64       { return s.emptyAcquireCount }
func (s *fakeStat) IdleConns() int32               { return s.idleConns }
func (s *fakeStat) MaxConns() int32                { return s.maxConns }
func (s *fakeStat) TotalConns() int32              { return s.totalConns }
func (s *fakeStat) NewConnsCount() int64           { return s.newConnsCount }
func (s *fakeStat) MaxLifetimeDestroyCount() int64 { return s.maxLifetimeDestroy }
func (s *fakeStat) MaxIdleDestroyCount() int64     { return s.maxIdleDestroy }

// newReporter собирает репортер напрямую, чтобы подменить snapshot fake-ом
// (NewPoolStatsReporter требует *pgxpool.Stat, который нельзя создать в тесте).
func newReporter(m *apitest.Metrics, snapshot func() poolStat) *PoolStatsReporter {
	return &PoolStatsReporter{
		snapshot: snapshot,
		interval: time.Hour,
		gauges:   newPoolStatsGauges(m),
	}
}

func runReporter(r *PoolStatsReporter) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		r.Run(ctx)
		close(done)
	}()
	// immediate-report выполняется синхронно в начале Run; ждём, пока
	// горутина успеет его сделать.
	time.Sleep(20 * time.Millisecond)
	cancel()
	<-done
}

func TestPoolStatsReporter_ImmediateReport(t *testing.T) {
	stat := &fakeStat{
		acquireCount:         10,
		acquireDuration:      1_500 * time.Millisecond, // 1.5s
		acquiredConns:        3,
		canceledAcquireCount: 1,
		constructingConns:    2,
		emptyAcquireCount:    4,
		idleConns:            5,
		maxConns:             20,
		totalConns:           8,
		newConnsCount:        6,
		maxLifetimeDestroy:   7,
		maxIdleDestroy:       9,
	}
	m := apitest.NewMetrics()

	r := newReporter(m, func() poolStat { return stat })
	runReporter(r)

	want := map[string]float64{
		"pgx_pool_acquire_count":              10,
		"pgx_pool_acquire_duration_seconds":   1.5,
		"pgx_pool_acquired_conns":             3,
		"pgx_pool_canceled_acquire_count":     1,
		"pgx_pool_constructing_conns":         2,
		"pgx_pool_empty_acquire_count":        4,
		"pgx_pool_idle_conns":                 5,
		"pgx_pool_max_conns":                  20,
		"pgx_pool_total_conns":                8,
		"pgx_pool_new_conns_count":            6,
		"pgx_pool_max_lifetime_destroy_count": 7,
		"pgx_pool_max_idle_destroy_count":     9,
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
	r := newReporter(m, func() poolStat { return nil })
	runReporter(r)

	// гейджи зарегистрированы, но Set ни разу не вызывался.
	for name, g := range m.Gauges {
		assert.Emptyf(t, g.Calls, "gauge %q should not receive Set when stats are nil", name)
	}
}

func TestNewPoolStatsReporter_NilStatFromPool(t *testing.T) {
	m := apitest.NewMetrics()
	r := NewPoolStatsReporter(nilPool{}, m, WithPoolStatsInterval(time.Hour))
	runReporter(r)

	for name, g := range m.Gauges {
		assert.Emptyf(t, g.Calls, "gauge %q should not receive Set when pool stat is nil", name)
	}
}
