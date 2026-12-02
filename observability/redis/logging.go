package observabilityredis

import (
	"context"
	"errors"
	"os"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/TraumTech/stapel-go/observability"
)

// EnvSuccessLogLevel — переменная окружения для уровня логирования успешных Redis команд.
// Допустимые значения: DEBUG, INFO, WARN, ERROR. По умолчанию DEBUG.
const EnvSuccessLogLevel = "OBSERVABILITY_REDIS_SUCCESS_LOG_LEVEL"

// loggingCollector логирует Redis команды.
type loggingCollector struct {
	logger       observability.Logger
	successLevel observability.Level
}

func newLoggingCollector(logger observability.Logger, successLevel observability.Level) *loggingCollector {
	return &loggingCollector{logger: logger, successLevel: successLevel}
}

func successLogLevelFromEnv() observability.Level {
	var level observability.Level
	if err := level.UnmarshalText([]byte(os.Getenv(EnvSuccessLogLevel))); err != nil {
		return observability.LevelDebug
	}
	return level
}

func (l *loggingCollector) log(ctx context.Context, operation string, duration time.Duration, err error) {
	if err != nil && !errors.Is(err, redis.Nil) {
		l.logger.Error(ctx, "redis command failed",
			observability.String("db.system", "redis"),
			observability.String("db.operation", operation),
			observability.Duration("db.duration", duration),
			observability.Err(err),
		)

		return
	}

	l.logger.Log(ctx, l.successLevel, "redis command completed",
		observability.String("db.system", "redis"),
		observability.String("db.operation", operation),
		observability.Duration("db.duration", duration),
	)
}

func (l *loggingCollector) logDial(ctx context.Context, network, addr string, duration time.Duration, err error) {
	if err != nil {
		l.logger.Error(ctx, "redis dial failed",
			observability.String("db.system", "redis"),
			observability.String("db.operation", "dial"),
			observability.String("network.transport", network),
			observability.String("server.address", addr),
			observability.Duration("db.duration", duration),
			observability.Err(err),
		)

		return
	}

	l.logger.Log(ctx, l.successLevel, "redis dial completed",
		observability.String("db.system", "redis"),
		observability.String("db.operation", "dial"),
		observability.String("network.transport", network),
		observability.String("server.address", addr),
		observability.Duration("db.duration", duration),
	)
}
