package observabilityhttp

import (
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/TraumTech/stapel-go/observability"
)

// EnvSuccessLogLevel — переменная окружения для уровня логирования успешных HTTP запросов.
// Допустимые значения: DEBUG, INFO, WARN, ERROR. По умолчанию DEBUG.
const EnvSuccessLogLevel = "OBSERVABILITY_HTTP_SUCCESS_LOG_LEVEL"

// LoggingMiddleware предоставляет HTTP middleware для структурированного логирования.
type LoggingMiddleware struct {
	logger       observability.Logger
	successLevel observability.Level
}

// NewLoggingMiddleware создаёт logging middleware.
// Уровень логирования успешных запросов: опция > OBSERVABILITY_HTTP_SUCCESS_LOG_LEVEL > DEBUG.
func NewLoggingMiddleware(logger observability.Logger, opts ...Option) *LoggingMiddleware {
	cfg := newConfig(opts...)
	return &LoggingMiddleware{
		logger:       logger,
		successLevel: cfg.successLevel,
	}
}

func successLogLevelFromEnv() observability.Level {
	var level observability.Level
	if err := level.UnmarshalText([]byte(os.Getenv(EnvSuccessLogLevel))); err != nil {
		return observability.LevelDebug
	}
	return level
}

// Handler возвращает http.Handler, логирующий запросы.
// Логирует поля: http.method, http.path, http.status_code, http.duration.
// При status >= 500 используется уровень Error, иначе Info.
func (m *LoggingMiddleware) Handler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		ww := newWrappedResponseWriter(w)

		next.ServeHTTP(ww, r)

		duration := time.Since(start)
		fields := []observability.Field{
			observability.String("http.method", r.Method),
			observability.String("http.path", r.URL.Path),
			observability.String("http.route", requestRoute(r)),
			observability.String("http.status_code", strconv.Itoa(ww.statusCode)),
			observability.Duration("http.duration", duration),
		}

		if ww.statusCode >= 500 {
			m.logger.Error(r.Context(), "http server request failed", fields...)
		} else {
			m.logger.Log(r.Context(), m.successLevel, "http server request completed", fields...)
		}
	})
}
