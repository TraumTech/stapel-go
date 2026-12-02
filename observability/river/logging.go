package observabilityriver

import (
	"context"
	"time"

	"github.com/riverqueue/river/rivertype"

	"github.com/TraumTech/stapel-go/observability"
)

// loggingCollector логирует insert/work операции.
type loggingCollector struct {
	logger       observability.Logger
	successLevel observability.Level
}

func newLoggingCollector(logger observability.Logger, successLevel observability.Level) *loggingCollector {
	return &loggingCollector{logger: logger, successLevel: successLevel}
}

func (l *loggingCollector) logInsert(ctx context.Context, kind string, count int, dur time.Duration, err error) {
	if err != nil {
		l.logger.Error(ctx, "river insert failed",
			observability.String("messaging.system", messagingSystem),
			observability.String("river.kind", kind),
			observability.Int("messaging.batch.size", count),
			observability.Duration("messaging.duration", dur),
			observability.Err(err),
		)
		return
	}

	l.logger.Log(ctx, l.successLevel, "river insert completed",
		observability.String("messaging.system", messagingSystem),
		observability.String("river.kind", kind),
		observability.Int("messaging.batch.size", count),
		observability.Duration("messaging.duration", dur),
	)
}

func (l *loggingCollector) logWork(ctx context.Context, job *rivertype.JobRow, dur time.Duration, err error) {
	if err != nil {
		l.logger.Error(ctx, "river work failed",
			observability.String("messaging.system", messagingSystem),
			observability.String("river.kind", job.Kind),
			observability.String("river.queue", job.Queue),
			observability.Int64("river.job_id", job.ID),
			observability.Int("river.attempt", job.Attempt),
			observability.Int("river.max_attempts", job.MaxAttempts),
			observability.Duration("messaging.duration", dur),
			observability.Err(err),
		)
		return
	}

	l.logger.Log(ctx, l.successLevel, "river work completed",
		observability.String("messaging.system", messagingSystem),
		observability.String("river.kind", job.Kind),
		observability.String("river.queue", job.Queue),
		observability.Int64("river.job_id", job.ID),
		observability.Int("river.attempt", job.Attempt),
		observability.Duration("messaging.duration", dur),
	)
}
