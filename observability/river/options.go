package observabilityriver

import (
	"os"

	"github.com/TraumTech/stapel-go/observability"
)

// EnvSuccessLogLevel — переменная окружения для уровня логирования успешных
// insert/work операций. Допустимые значения: DEBUG, INFO, WARN, ERROR.
// По умолчанию DEBUG.
const EnvSuccessLogLevel = "OBSERVABILITY_RIVER_SUCCESS_LOG_LEVEL"

// Option конфигурирует middleware.
type Option func(*options)

type options struct {
	successLevel observability.Level
}

// WithSuccessLogLevel задаёт уровень логирования успешных операций.
// Приоритет: опция > OBSERVABILITY_RIVER_SUCCESS_LOG_LEVEL > DEBUG.
func WithSuccessLogLevel(level observability.Level) Option {
	return func(o *options) {
		o.successLevel = level
	}
}

func resolveOptions(opts []Option) options {
	o := options{
		successLevel: successLogLevelFromEnv(),
	}
	for _, opt := range opts {
		opt(&o)
	}
	return o
}

func successLogLevelFromEnv() observability.Level {
	var level observability.Level
	if err := level.UnmarshalText([]byte(os.Getenv(EnvSuccessLogLevel))); err != nil {
		return observability.LevelDebug
	}
	return level
}
