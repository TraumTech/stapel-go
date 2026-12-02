package observabilitymongo

import (
	"context"
	"sync"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/event"

	"github.com/TraumTech/stapel-go/observability"
)

// commandInfo хранит контекст команды между Started и Succeeded/Failed.
// В mongo-driver v1 DatabaseName доступен только в CommandStartedEvent,
// поэтому сохраняем его для использования в finish-обработчиках.
type commandInfo struct {
	comment  string
	database string
}

// Monitor объединяет logging, metrics и tracing коллекторы для MongoDB команд.
type Monitor struct {
	logging *loggingCollector
	metrics *metricsCollector
	tracer  *tracingCollector
	infos   sync.Map // map[int64]commandInfo — контекст по RequestID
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
			collection := extractCollection(evt.Command, evt.CommandName)

			m.infos.Store(evt.RequestID, commandInfo{
				comment:  comment,
				database: evt.DatabaseName,
			})

			m.tracer.started(ctx, evt, comment, collection)
			m.logging.started(ctx, evt, comment)
		},
		Succeeded: func(ctx context.Context, evt *event.CommandSucceededEvent) {
			var info commandInfo
			if v, ok := m.infos.LoadAndDelete(evt.RequestID); ok {
				info = v.(commandInfo)
			}
			m.tracer.succeeded(ctx, evt)
			m.metrics.succeeded(ctx, evt, info.database)
			m.logging.succeeded(ctx, evt, info.database, info.comment)
		},
		Failed: func(ctx context.Context, evt *event.CommandFailedEvent) {
			var info commandInfo
			if v, ok := m.infos.LoadAndDelete(evt.RequestID); ok {
				info = v.(commandInfo)
			}
			m.tracer.failed(ctx, evt)
			m.metrics.failed(ctx, evt, info.database)
			m.logging.failed(ctx, evt, info.database, info.comment)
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
