package observabilityredis

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/TraumTech/stapel-go/observability"
)

const defaultPoolStatsInterval = 10 * time.Second

// PoolStatter — подмножество интерфейса клиента go-redis, достаточное для
// отчёта о состоянии connection pool. Удовлетворяется *redis.Client,
// *redis.ClusterClient, *redis.Ring и др.
type PoolStatter interface {
	PoolStats() *redis.PoolStats
}

// PoolStatsReporter периодически снимает go-redis PoolStats и публикует
// их в виде гейджей через observability.Metrics:
//
//   - redis_pool_hits                     — число повторно использованных коннектов
//   - redis_pool_misses                   — число коннектов, созданных в момент запроса
//   - redis_pool_timeouts                 — число тайм-аутов ожидания коннекта
//   - redis_pool_wait_count               — сколько раз приходилось ждать коннект
//   - redis_pool_wait_duration_seconds    — суммарное время ожидания, сек
//   - redis_pool_unusable                 — число помеченных как непригодные коннектов
//   - redis_pool_total_conns              — текущее общее число коннектов в пуле
//   - redis_pool_idle_conns               — текущее число свободных коннектов
//   - redis_pool_stale_conns              — суммарно удалённых stale-коннектов
//   - redis_pool_pending_requests         — текущее число ожидающих запросов
type PoolStatsReporter struct {
	client   PoolStatter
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
func NewPoolStatsReporter(client PoolStatter, m observability.Metrics, opts ...PoolStatsReporterOption) *PoolStatsReporter {
	r := &PoolStatsReporter{
		client:   client,
		interval: defaultPoolStatsInterval,
		gauges:   newPoolStatsGauges(m),
	}
	for _, opt := range opts {
		opt(r)
	}
	return r
}

// Run опрашивает PoolStats() c заданным интервалом и публикует значения
// до отмены ctx. Делает один immediate-report сразу при старте.
func (r *PoolStatsReporter) Run(ctx context.Context) {
	r.gauges.report(ctx, r.client.PoolStats())

	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.gauges.report(ctx, r.client.PoolStats())
		}
	}
}

type poolStatsGauges struct {
	hits            observability.Gauge
	misses          observability.Gauge
	timeouts        observability.Gauge
	waitCount       observability.Gauge
	waitDuration    observability.Gauge
	unusable        observability.Gauge
	totalConns      observability.Gauge
	idleConns       observability.Gauge
	staleConns      observability.Gauge
	pendingRequests observability.Gauge
}

func newPoolStatsGauges(m observability.Metrics) poolStatsGauges {
	return poolStatsGauges{
		hits: m.Gauge("redis_pool_hits",
			observability.WithHelp("Number of times free connection was found in the pool")),
		misses: m.Gauge("redis_pool_misses",
			observability.WithHelp("Number of times free connection was NOT found in the pool")),
		timeouts: m.Gauge("redis_pool_timeouts",
			observability.WithHelp("Number of times a wait timeout occurred")),
		waitCount: m.Gauge("redis_pool_wait_count",
			observability.WithHelp("Number of times a connection was waited")),
		waitDuration: m.Gauge("redis_pool_wait_duration_seconds",
			observability.WithHelp("Total time spent waiting for a connection, in seconds")),
		unusable: m.Gauge("redis_pool_unusable",
			observability.WithHelp("Number of times a connection was found to be unusable")),
		totalConns: m.Gauge("redis_pool_total_conns",
			observability.WithHelp("Current number of total connections in the pool")),
		idleConns: m.Gauge("redis_pool_idle_conns",
			observability.WithHelp("Current number of idle connections in the pool")),
		staleConns: m.Gauge("redis_pool_stale_conns",
			observability.WithHelp("Number of stale connections removed from the pool")),
		pendingRequests: m.Gauge("redis_pool_pending_requests",
			observability.WithHelp("Current number of pending requests waiting for a connection")),
	}
}

func (g poolStatsGauges) report(ctx context.Context, s *redis.PoolStats) {
	if s == nil {
		return
	}
	g.hits.Set(ctx, float64(s.Hits))
	g.misses.Set(ctx, float64(s.Misses))
	g.timeouts.Set(ctx, float64(s.Timeouts))
	g.waitCount.Set(ctx, float64(s.WaitCount))
	g.waitDuration.Set(ctx, float64(s.WaitDurationNs)/1e9)
	g.unusable.Set(ctx, float64(s.Unusable))
	g.totalConns.Set(ctx, float64(s.TotalConns))
	g.idleConns.Set(ctx, float64(s.IdleConns))
	g.staleConns.Set(ctx, float64(s.StaleConns))
	g.pendingRequests.Set(ctx, float64(s.PendingRequests))
}
