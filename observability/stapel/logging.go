package stapelobservability

import (
	"os"

	"github.com/TraumTech/stapel-go/observability"
)

func logLevelFromEnv() observability.Level {
	switch os.Getenv(EnvLogLevel) {
	case "DEBUG":
		return observability.LevelDebug
	case "WARN":
		return observability.LevelWarn
	case "ERROR":
		return observability.LevelError
	default:
		return observability.LevelInfo
	}
}

func logEncodingFromEnv() observability.LogEncoding {
	switch os.Getenv(EnvLogEncoding) {
	case "PLAIN":
		return observability.LogEncodingPlain
	default:
		return observability.LogEncodingJSON
	}
}
