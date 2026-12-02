package observabilityfranzgo

import (
	"context"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/TraumTech/stapel-go/observability"
)

// loggingCollector логирует produce/consume операции.
type loggingCollector struct {
	logger       observability.Logger
	successLevel observability.Level
}

func newLoggingCollector(logger observability.Logger, successLevel observability.Level) *loggingCollector {
	return &loggingCollector{logger: logger, successLevel: successLevel}
}

func (l *loggingCollector) logProduce(ctx context.Context, topic string, dur time.Duration, err error) {
	if err != nil {
		l.logger.Error(ctx, "kafka produce failed",
			observability.String("messaging.system", messagingSystem),
			observability.String("messaging.destination", topic),
			observability.Duration("messaging.duration", dur),
			observability.Err(err),
		)
		return
	}

	l.logger.Log(ctx, l.successLevel, "kafka produce completed",
		observability.String("messaging.system", messagingSystem),
		observability.String("messaging.destination", topic),
		observability.Duration("messaging.duration", dur),
	)
}

func (l *loggingCollector) logConsume(ctx context.Context, r *kgo.Record, dur time.Duration, err error) {
	if err != nil {
		l.logger.Error(ctx, "kafka consume failed",
			observability.String("messaging.system", messagingSystem),
			observability.String("messaging.source", r.Topic),
			observability.Int("messaging.kafka.partition", int(r.Partition)),
			observability.Int64("messaging.kafka.offset", r.Offset),
			observability.Duration("messaging.duration", dur),
			observability.Err(err),
		)
		return
	}

	l.logger.Log(ctx, l.successLevel, "kafka consume completed",
		observability.String("messaging.system", messagingSystem),
		observability.String("messaging.source", r.Topic),
		observability.Int("messaging.kafka.partition", int(r.Partition)),
		observability.Int64("messaging.kafka.offset", r.Offset),
		observability.Duration("messaging.duration", dur),
	)
}

func (l *loggingCollector) logConsumeBatch(ctx context.Context, topic string, partition int32, size int, dur time.Duration, err error) {
	if err != nil {
		l.logger.Error(ctx, "kafka consume batch failed",
			observability.String("messaging.system", messagingSystem),
			observability.String("messaging.source", topic),
			observability.Int("messaging.kafka.partition", int(partition)),
			observability.Int("messaging.batch.size", size),
			observability.Duration("messaging.duration", dur),
			observability.Err(err),
		)
		return
	}

	l.logger.Log(ctx, l.successLevel, "kafka consume batch completed",
		observability.String("messaging.system", messagingSystem),
		observability.String("messaging.source", topic),
		observability.Int("messaging.kafka.partition", int(partition)),
		observability.Int("messaging.batch.size", size),
		observability.Duration("messaging.duration", dur),
	)
}
