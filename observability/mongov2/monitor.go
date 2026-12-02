package observabilitymongov2

import (
	"context"
	"sync"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"

	"github.com/TraumTech/stapel-go/observability"
)

// Monitor объединяет logging, metrics и tracing коллекторы для MongoDB команд.
type Monitor struct {
	logging  *loggingCollector
	metrics  *metricsCollector
	tracer   *tracingCollector
	comments sync.Map // map[int64]string — comment по RequestID
}

// MonitorOption конфигурирует Monitor.
type MonitorOption func(*monitorOptions)

type monitorOptions struct {
	successLevel *observability.Level
}

// WithSuccessLogLevel задаёт уровень логирования успешных MongoDB команд.
// Приоритет: опция > OBSERVABILITY_MONGO_SUCCESS_LOG_LEVEL > DEBUG.
func WithSuccessLogLevel(level observability.Level) MonitorOption {
	return func(o *monitorOptions) {
		o.successLevel = &level
	}
}

// NewMonitor создаёт *event.CommandMonitor из Observer для observability MongoDB-операций.
func NewMonitor(obs observability.Observer, opts ...MonitorOption) *event.CommandMonitor {
	o := &monitorOptions{}
	for _, opt := range opts {
		opt(o)
	}

	successLevel := successLogLevelFromEnv()
	if o.successLevel != nil {
		successLevel = *o.successLevel
	}

	m := &Monitor{
		logging: newLoggingCollector(obs, successLevel),
		metrics: newMetricsCollector(obs),
		tracer:  newTracingCollector(obs),
	}

	return &event.CommandMonitor{
		Started: func(ctx context.Context, evt *event.CommandStartedEvent) {
			comment := extractComment(evt.Command)
			if comment != "" {
				m.comments.Store(evt.RequestID, comment)
			}
			collection := extractCollection(evt.Command, evt.CommandName)
			m.tracer.started(ctx, evt, comment, collection)
			m.logging.started(ctx, evt, comment)
		},
		Succeeded: func(ctx context.Context, evt *event.CommandSucceededEvent) {
			comment, _ := m.comments.LoadAndDelete(evt.RequestID)
			commentStr, _ := comment.(string)
			m.tracer.succeeded(ctx, evt)
			m.metrics.succeeded(ctx, evt)
			m.logging.succeeded(ctx, evt, commentStr)
		},
		Failed: func(ctx context.Context, evt *event.CommandFailedEvent) {
			comment, _ := m.comments.LoadAndDelete(evt.RequestID)
			commentStr, _ := comment.(string)
			m.tracer.failed(ctx, evt)
			m.metrics.failed(ctx, evt)
			m.logging.failed(ctx, evt, commentStr)
		},
	}
}

// extractComment извлекает строковое значение поля "comment" из BSON-команды.
func extractComment(cmd bson.Raw) string {
	if cmd == nil {
		return ""
	}
	val, err := cmd.LookupErr("comment")
	if err != nil {
		return ""
	}
	s, ok := val.StringValueOK()
	if !ok {
		return ""
	}
	return s
}

// extractCollection извлекает имя коллекции из BSON-команды.
// В MongoDB коллекция — строковое значение ключа, совпадающего с именем команды:
// {"find": "users", ...} → "users"
func extractCollection(cmd bson.Raw, commandName string) string {
	if cmd == nil {
		return ""
	}
	val, err := cmd.LookupErr(commandName)
	if err != nil {
		return ""
	}
	s, ok := val.StringValueOK()
	if !ok {
		return ""
	}
	return s
}
