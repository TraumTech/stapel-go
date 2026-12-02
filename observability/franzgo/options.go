package observabilityfranzgo

import (
	"os"
	"time"

	"github.com/TraumTech/stapel-go/observability"
)

// EnvSuccessLogLevel — переменная окружения для уровня логирования успешных
// produce/consume операций. Допустимые значения: DEBUG, INFO, WARN, ERROR.
// По умолчанию DEBUG.
const EnvSuccessLogLevel = "OBSERVABILITY_KAFKA_SUCCESS_LOG_LEVEL"

// EnvLagInterval — переменная окружения для интервала опроса отставания
// consumer-группы (LagReporter). Значение в формате time.ParseDuration
// (например, 15s, 1m). По умолчанию 30s.
const EnvLagInterval = "OBSERVABILITY_KAFKA_LAG_INTERVAL"

const defaultLagInterval = 15 * time.Second

// Option конфигурирует Producer, Consumer, Hooks и LagReporter.
type Option func(*options)

type options struct {
	successLevel observability.Level
	lagInterval  time.Duration
}

// WithSuccessLogLevel задаёт уровень логирования успешных операций.
// Приоритет: опция > OBSERVABILITY_KAFKA_SUCCESS_LOG_LEVEL > DEBUG.
func WithSuccessLogLevel(level observability.Level) Option {
	return func(o *options) {
		o.successLevel = level
	}
}

// WithLagInterval задаёт интервал опроса отставания consumer-группы.
// Приоритет: опция > OBSERVABILITY_KAFKA_LAG_INTERVAL > 30s.
func WithLagInterval(interval time.Duration) Option {
	return func(o *options) {
		if interval > 0 {
			o.lagInterval = interval
		}
	}
}

func resolveOptions(opts []Option) options {
	o := options{
		successLevel: successLogLevelFromEnv(),
		lagInterval:  lagIntervalFromEnv(),
	}
	for _, opt := range opts {
		opt(&o)
	}
	return o
}

func lagIntervalFromEnv() time.Duration {
	d, err := time.ParseDuration(os.Getenv(EnvLagInterval))
	if err != nil || d <= 0 {
		return defaultLagInterval
	}
	return d
}

func successLogLevelFromEnv() observability.Level {
	var level observability.Level
	if err := level.UnmarshalText([]byte(os.Getenv(EnvSuccessLogLevel))); err != nil {
		return observability.LevelDebug
	}
	return level
}
