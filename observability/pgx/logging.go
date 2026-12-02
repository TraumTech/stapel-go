package observabilitypgx

import (
	"context"
	"os"
	"time"

	"github.com/TraumTech/stapel-go/observability"
)

// EnvSuccessLogLevel — переменная окружения для уровня логирования успешных pgx запросов.
// Допустимые значения: DEBUG, INFO, WARN, ERROR. По умолчанию DEBUG.
const EnvSuccessLogLevel = "OBSERVABILITY_PGX_SUCCESS_LOG_LEVEL"

// loggingCollector logs pgx operations.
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

func (l *loggingCollector) log(ctx context.Context, operation, sql string, duration time.Duration, err error) {
	if isFailure(err) {
		l.logger.Error(ctx, "pgx query failed",
			observability.String("db.system", "postgresql"),
			observability.String("db.operation", operation),
			observability.String("db.statement", sql),
			observability.Duration("db.duration", duration),
			observability.Err(err),
		)

		return
	}

	l.logger.Log(ctx, l.successLevel, "pgx query completed",
		observability.String("db.system", "postgresql"),
		observability.String("db.operation", operation),
		observability.String("db.statement", sql),
		observability.Duration("db.duration", duration),
	)
}

func (l *loggingCollector) logBatchQuery(ctx context.Context, operation, sql string, err error) {
	if !isFailure(err) {
		return
	}

	l.logger.Error(ctx, "pgx batch query failed",
		observability.String("db.system", "postgresql"),
		observability.String("db.operation", operation),
		observability.String("db.statement", sql),
		observability.Err(err),
	)
}
