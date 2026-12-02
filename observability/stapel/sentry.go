package stapelobservability

import (
	"os"
	"strconv"
)

func sentryDSNFromEnv() string {
	return os.Getenv(EnvSentryDSN)
}

// sentryEnabledFromEnv сообщает, включена ли интеграция Sentry. По умолчанию
// включена (при заданном DSN); OBSERVABILITY_SENTRY_ENABLED=false выключает её.
func sentryEnabledFromEnv() bool {
	v := os.Getenv(EnvSentryEnabled)
	if v == "" {
		return true
	}
	enabled, err := strconv.ParseBool(v)
	if err != nil {
		return true
	}
	return enabled
}
