package observabilitysentry

import (
	"fmt"

	"github.com/getsentry/sentry-go"

	"github.com/TraumTech/stapel-go/observability"
)

// errorFieldKey — ключ поля, в котором observability.Err хранит объект ошибки.
const errorFieldKey = "error"

// tagKeys — ключи полей, которые попадают в Sentry как индексируемые теги
// (по ним удобно фильтровать события). Остальные поля идут в extra.
var tagKeys = map[string]struct{}{
	"service":     {},
	"environment": {},
	"component":   {},
	"trace_id":    {},
	"span_id":     {},
}

// toSentryLevel отображает уровень логирования observability на уровень Sentry.
func toSentryLevel(level observability.Level) sentry.Level {
	switch level {
	case observability.LevelDebug:
		return sentry.LevelDebug
	case observability.LevelInfo:
		return sentry.LevelInfo
	case observability.LevelWarn:
		return sentry.LevelWarning
	case observability.LevelError:
		return sentry.LevelError
	default:
		return sentry.LevelInfo
	}
}

// errorFromFields извлекает объект ошибки из поля observability.Err(err).
func errorFromFields(fields []observability.Field) error {
	for _, f := range fields {
		if f.Key() == errorFieldKey {
			if err, ok := f.Value().(error); ok {
				return err
			}
		}
	}
	return nil
}

// applyFields раскладывает поля по scope: error пропускается (он уходит в
// CaptureException), известные ключи — в теги, остальные — в extra.
func applyFields(scope *sentry.Scope, fields []observability.Field) {
	for _, f := range fields {
		key := f.Key()
		if key == errorFieldKey {
			continue
		}
		if _, ok := tagKeys[key]; ok {
			scope.SetTag(key, fmt.Sprint(f.Value()))
			continue
		}
		scope.SetExtra(key, f.Value())
	}
}

// fieldsToData конвертирует поля в map для breadcrumb.Data, исключая error.
func fieldsToData(fields []observability.Field) map[string]any {
	if len(fields) == 0 {
		return nil
	}
	data := make(map[string]any, len(fields))
	for _, f := range fields {
		if f.Key() == errorFieldKey {
			continue
		}
		data[f.Key()] = f.Value()
	}
	if len(data) == 0 {
		return nil
	}
	return data
}
