package observabilitykafkago

import (
	"os"
	"time"

	"github.com/TraumTech/stapel-go/observability"
)

// EnvSuccessLogLevel — переменная окружения для уровня логирования успешных
// produce/consume операций. Допустимые значения: DEBUG, INFO, WARN, ERROR.
// По умолчанию DEBUG.
const EnvSuccessLogLevel = "OBSERVABILITY_KAFKA_SUCCESS_LOG_LEVEL"

// EnvStatsInterval — переменная окружения для интервала опроса Stats()
// транспортного слоя (StatsReporter). Значение в формате time.ParseDuration
// (например, 15s, 1m). По умолчанию 15s.
const EnvStatsInterval = "OBSERVABILITY_KAFKA_STATS_INTERVAL"

const defaultStatsInterval = 15 * time.Second

// Option конфигурирует Producer, Consumer и StatsReporter.
type Option func(*options)

type options struct {
	successLevel  observability.Level
	statsInterval time.Duration
}

// WithSuccessLogLevel задаёт уровень логирования успешных операций.
// Приоритет: опция > OBSERVABILITY_KAFKA_SUCCESS_LOG_LEVEL > DEBUG.
func WithSuccessLogLevel(level observability.Level) Option {
	return func(o *options) {
		o.successLevel = level
	}
}

// WithStatsInterval задаёт интервал опроса Stats() транспортного слоя.
// Приоритет: опция > OBSERVABILITY_KAFKA_STATS_INTERVAL > 15s.
func WithStatsInterval(interval time.Duration) Option {
	return func(o *options) {
		if interval > 0 {
			o.statsInterval = interval
		}
	}
}

func resolveOptions(opts []Option) options {
	o := options{
		successLevel:  successLogLevelFromEnv(),
		statsInterval: statsIntervalFromEnv(),
	}
	for _, opt := range opts {
		opt(&o)
	}
	return o
}

func statsIntervalFromEnv() time.Duration {
	d, err := time.ParseDuration(os.Getenv(EnvStatsInterval))
	if err != nil || d <= 0 {
		return defaultStatsInterval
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
