package observabilityredis

import (
	"context"
	"net"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/TraumTech/stapel-go/observability"
)

// Hook объединяет logging, metrics и tracing коллекторы для Redis команд.
type Hook struct {
	logging *loggingCollector
	metrics *metricsCollector
	tracer  *tracingCollector
}

// HookOption конфигурирует Hook.
type HookOption func(*hookOptions)

type hookOptions struct {
	successLevel *observability.Level
}

// WithSuccessLogLevel задаёт уровень логирования успешных Redis команд.
// Приоритет: опция > OBSERVABILITY_REDIS_SUCCESS_LOG_LEVEL > DEBUG.
func WithSuccessLogLevel(level observability.Level) HookOption {
	return func(o *hookOptions) {
		o.successLevel = &level
	}
}

// NewHook создаёт redis.Hook из Observer для observability Redis-операций.
func NewHook(obs observability.Observer, opts ...HookOption) *Hook {
	o := &hookOptions{}
	for _, opt := range opts {
		opt(o)
	}

	successLevel := successLogLevelFromEnv()
	if o.successLevel != nil {
		successLevel = *o.successLevel
	}

	return &Hook{
		logging: newLoggingCollector(obs, successLevel),
		metrics: newMetricsCollector(obs),
		tracer:  newTracingCollector(obs),
	}
}

// DialHook оборачивает установку соединения: tracing → next → metrics + logging.
// Время dial go-redis иначе незаметно сворачивается в длительность той команды,
// что инициировала открытие коннекта (ProcessHook меряет pool.Get()+dial+RTT).
// Отдельная метрика отделяет хвост установки соединения (напр. TCP SYN RTO ~1s)
// от собственно времени выполнения Redis-команды.
func (h *Hook) DialHook(next redis.DialHook) redis.DialHook {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		ctx, span := h.tracer.startDial(ctx, network, addr)
		start := time.Now()

		conn, err := next(ctx, network, addr)

		duration := time.Since(start)
		h.tracer.end(span, err)
		h.metrics.recordDial(ctx, network, duration, err)
		h.logging.logDial(ctx, network, addr, duration, err)

		return conn, err
	}
}

// ProcessHook оборачивает одну Redis команду: tracing → next → metrics + logging.
func (h *Hook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		ctx, span := h.tracer.start(ctx, cmd.FullName())
		start := time.Now()

		err := next(ctx, cmd)

		duration := time.Since(start)
		h.tracer.end(span, err)
		h.metrics.record(ctx, cmd.FullName(), duration, err)
		h.logging.log(ctx, cmd.FullName(), duration, err)

		return err
	}
}

// ProcessPipelineHook оборачивает pipeline: tracing → next → metrics + logging.
func (h *Hook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		ctx, span := h.tracer.start(ctx, "pipeline")
		start := time.Now()

		err := next(ctx, cmds)

		duration := time.Since(start)
		h.tracer.end(span, err)
		h.metrics.record(ctx, "pipeline", duration, err)
		h.logging.log(ctx, "pipeline", duration, err)

		return err
	}
}

// Compile-time check: Hook implements redis.Hook.
var _ redis.Hook = (*Hook)(nil)
