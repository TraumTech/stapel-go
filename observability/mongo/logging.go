package observabilitymongo

import (
	"context"
	"errors"
	"os"

	"go.mongodb.org/mongo-driver/event"

	"github.com/TraumTech/stapel-go/observability"
)

// EnvSuccessLogLevel — переменная окружения для уровня логирования успешных MongoDB команд.
// Допустимые значения: DEBUG, INFO, WARN, ERROR. По умолчанию DEBUG.
const EnvSuccessLogLevel = "OBSERVABILITY_MONGO_SUCCESS_LOG_LEVEL"

// loggingCollector логирует MongoDB команды.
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

func (l *loggingCollector) started(ctx context.Context, evt *event.CommandStartedEvent, comment string) {
	fields := []observability.Field{
		observability.String("db.system", "mongodb"),
		observability.String("db.name", evt.DatabaseName),
		observability.String("db.operation", evt.CommandName),
	}
	if comment != "" {
		fields = append(fields, observability.String("db.comment", comment))
	}
	l.logger.Log(ctx, l.successLevel, "mongodb command started", fields...)
}

func (l *loggingCollector) succeeded(ctx context.Context, evt *event.CommandSucceededEvent, database, comment string) {
	fields := []observability.Field{
		observability.String("db.system", "mongodb"),
		observability.String("db.name", database),
		observability.String("db.operation", evt.CommandName),
		observability.Duration("db.duration", evt.Duration),
	}
	if comment != "" {
		fields = append(fields, observability.String("db.comment", comment))
	}
	l.logger.Log(ctx, l.successLevel, "mongodb command succeeded", fields...)
}

func (l *loggingCollector) failed(ctx context.Context, evt *event.CommandFailedEvent, database, comment string) {
	fields := []observability.Field{
		observability.String("db.system", "mongodb"),
		observability.String("db.name", database),
		observability.String("db.operation", evt.CommandName),
		observability.Duration("db.duration", evt.Duration),
		observability.Err(errors.New(evt.Failure)),
	}
	if comment != "" {
		fields = append(fields, observability.String("db.comment", comment))
	}
	l.logger.Error(ctx, "mongodb command failed", fields...)
}
