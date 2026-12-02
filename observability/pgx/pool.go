package observabilitypgx

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/TraumTech/stapel-go/observability"
)

const defaultPoolStatsInterval = 10 * time.Second

// PoolStatter — подмножество API клиента pgx, достаточное для отчёта о
// состоянии connection pool. Удовлетворяется *pgxpool.Pool.
type PoolStatter interface {
	Stat() *pgxpool.Stat
}

// poolStat — набор методов снимка пула, используемых репортером.
// Удовлетворяется *pgxpool.Stat и используется для развязки логики
// публикации метрик от конкретного типа pgxpool.Stat (поля которого
// неэкспортируемы и не конструируются в тестах).
type poolStat interface {
	AcquireCount() int64
	AcquireDuration() time.Duration
	AcquiredConns() int32
	CanceledAcquireCount() int64
	ConstructingConns() int32
	EmptyAcquireCount() int64
	IdleConns() int32
	MaxConns() int32
	TotalConns() int32
	NewConnsCount() int64
	MaxLifetimeDestroyCount() int64
	MaxIdleDestroyCount() int64
}

// PoolStatsReporter периодически снимает pgxpool.Stat и публикует значения
// в виде гейджей через observability.Metrics:
//
//   - pgx_pool_acquire_count                — суммарное число успешных acquire
//   - pgx_pool_acquire_duration_seconds     — суммарное время успешных acquire, сек
//   - pgx_pool_acquired_conns               — текущее число занятых коннектов
//   - pgx_pool_canceled_acquire_count       — число acquire, отменённых контекстом
//   - pgx_pool_constructing_conns           — текущее число создаваемых коннектов
//   - pgx_pool_empty_acquire_count          — число acquire, ждавших коннект (пул был пуст)
//   - pgx_pool_idle_conns                   — текущее число свободных коннектов
//   - pgx_pool_max_conns                    — максимальный размер пула
//   - pgx_pool_total_conns                  — текущее общее число коннектов в пуле
//   - pgx_pool_new_conns_count              — суммарное число открытых новых коннектов
//   - pgx_pool_max_lifetime_destroy_count   — число коннектов, закрытых по MaxConnLifetime
//   - pgx_pool_max_idle_destroy_count       — число коннектов, закрытых по MaxConnIdleTime
type PoolStatsReporter struct {
	snapshot func() poolStat
	interval time.Duration
	gauges   poolStatsGauges
}

// PoolStatsReporterOption конфигурирует PoolStatsReporter.
type PoolStatsReporterOption func(*PoolStatsReporter)

// WithPoolStatsInterval задаёт период опроса (по умолчанию 10s).
func WithPoolStatsInterval(d time.Duration) PoolStatsReporterOption {
	return func(r *PoolStatsReporter) {
		r.interval = d
	}
}

// NewPoolStatsReporter регистрирует гейджи в m и возвращает репортер.
// Вызывайте Run в отдельной горутине; репортер прекратит работу при отмене ctx.
func NewPoolStatsReporter(pool PoolStatter, m observability.Metrics, opts ...PoolStatsReporterOption) *PoolStatsReporter {
	r := &PoolStatsReporter{
		snapshot: func() poolStat {
			s := pool.Stat()
			if s == nil {
				return nil
			}
			return s
		},
		interval: defaultPoolStatsInterval,
		gauges:   newPoolStatsGauges(m),
	}
	for _, opt := range opts {
		opt(r)
	}
	return r
}

// Run опрашивает Stat() c заданным интервалом и публикует значения
// до отмены ctx. Делает один immediate-report сразу при старте.
func (r *PoolStatsReporter) Run(ctx context.Context) {
	r.gauges.report(ctx, r.snapshot())

	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.gauges.report(ctx, r.snapshot())
		}
	}
}

type poolStatsGauges struct {
	acquireCount         observability.Gauge
	acquireDuration      observability.Gauge
	acquiredConns        observability.Gauge
	canceledAcquireCount observability.Gauge
	constructingConns    observability.Gauge
	emptyAcquireCount    observability.Gauge
	idleConns            observability.Gauge
	maxConns             observability.Gauge
	totalConns           observability.Gauge
	newConnsCount        observability.Gauge
	maxLifetimeDestroy   observability.Gauge
	maxIdleDestroy       observability.Gauge
}

func newPoolStatsGauges(m observability.Metrics) poolStatsGauges {
	return poolStatsGauges{
		acquireCount: m.Gauge("pgx_pool_acquire_count",
			observability.WithHelp("Cumulative count of successful acquires from the pool")),
		acquireDuration: m.Gauge("pgx_pool_acquire_duration_seconds",
			observability.WithHelp("Total duration of all successful acquires from the pool, in seconds")),
		acquiredConns: m.Gauge("pgx_pool_acquired_conns",
			observability.WithHelp("Current number of acquired connections in the pool")),
		canceledAcquireCount: m.Gauge("pgx_pool_canceled_acquire_count",
			observability.WithHelp("Cumulative count of acquires canceled by a context")),
		constructingConns: m.Gauge("pgx_pool_constructing_conns",
			observability.WithHelp("Current number of connections with construction in progress")),
		emptyAcquireCount: m.Gauge("pgx_pool_empty_acquire_count",
			observability.WithHelp("Cumulative count of acquires that waited because the pool was empty")),
		idleConns: m.Gauge("pgx_pool_idle_conns",
			observability.WithHelp("Current number of idle connections in the pool")),
		maxConns: m.Gauge("pgx_pool_max_conns",
			observability.WithHelp("Maximum size of the pool")),
		totalConns: m.Gauge("pgx_pool_total_conns",
			observability.WithHelp("Current number of total connections in the pool")),
		newConnsCount: m.Gauge("pgx_pool_new_conns_count",
			observability.WithHelp("Cumulative count of new connections opened")),
		maxLifetimeDestroy: m.Gauge("pgx_pool_max_lifetime_destroy_count",
			observability.WithHelp("Cumulative count of connections destroyed due to MaxConnLifetime")),
		maxIdleDestroy: m.Gauge("pgx_pool_max_idle_destroy_count",
			observability.WithHelp("Cumulative count of connections destroyed due to MaxConnIdleTime")),
	}
}

func (g poolStatsGauges) report(ctx context.Context, s poolStat) {
	if s == nil {
		return
	}
	g.acquireCount.Set(ctx, float64(s.AcquireCount()))
	g.acquireDuration.Set(ctx, s.AcquireDuration().Seconds())
	g.acquiredConns.Set(ctx, float64(s.AcquiredConns()))
	g.canceledAcquireCount.Set(ctx, float64(s.CanceledAcquireCount()))
	g.constructingConns.Set(ctx, float64(s.ConstructingConns()))
	g.emptyAcquireCount.Set(ctx, float64(s.EmptyAcquireCount()))
	g.idleConns.Set(ctx, float64(s.IdleConns()))
	g.maxConns.Set(ctx, float64(s.MaxConns()))
	g.totalConns.Set(ctx, float64(s.TotalConns()))
	g.newConnsCount.Set(ctx, float64(s.NewConnsCount()))
	g.maxLifetimeDestroy.Set(ctx, float64(s.MaxLifetimeDestroyCount()))
	g.maxIdleDestroy.Set(ctx, float64(s.MaxIdleDestroyCount()))
}
