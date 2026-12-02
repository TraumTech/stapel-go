package observabilityhttp

import (
	"net/http"

	"github.com/TraumTech/stapel-go/observability"
)

// defaultIgnoredPaths — служебные эндпоинты, для которых по умолчанию не
// собираются логи, метрики и трассировки (health/readiness/liveness/metrics).
// Сверка идёт по точному совпадению r.URL.Path.
var defaultIgnoredPaths = []string{
	"/health",
	"/healthz",
	"/ready",
	"/readyz",
	"/live",
	"/livez",
	"/metrics",
}

// config — общая конфигурация middleware: уровень логирования успешных
// запросов и предикат игнорирования.
type config struct {
	successLevel observability.Level
	ignore       func(*http.Request) bool
}

// Option конфигурирует middleware.
type Option func(*config)

// LoggingOption — устаревший псевдоним Option, оставлен для обратной
// совместимости.
//
// Deprecated: используйте Option.
type LoggingOption = Option

// newConfig применяет значения по умолчанию, затем переданные опции.
// По умолчанию: уровень успешных логов из окружения, игнор defaultIgnoredPaths.
func newConfig(opts ...Option) config {
	c := config{
		successLevel: successLogLevelFromEnv(),
		ignore:       ignorePaths(defaultIgnoredPaths),
	}
	for _, opt := range opts {
		opt(&c)
	}
	return c
}

// WithSuccessLogLevel задаёт уровень логирования успешных запросов.
// Приоритет: опция > OBSERVABILITY_HTTP_SUCCESS_LOG_LEVEL > DEBUG.
func WithSuccessLogLevel(level observability.Level) Option {
	return func(c *config) {
		c.successLevel = level
	}
}

// WithIgnoredPaths задаёт набор путей (точное совпадение r.URL.Path), для
// которых полностью отключаются логи, метрики и трассировки. Заменяет набор
// по умолчанию. Вызов без аргументов отключает игнорирование (наблюдаются все
// запросы).
func WithIgnoredPaths(paths ...string) Option {
	return func(c *config) {
		c.ignore = ignorePaths(paths)
	}
}

// WithIgnoreFunc задаёт произвольный предикат игнорирования запроса.
// Если fn возвращает true — запрос не наблюдается. Заменяет набор по умолчанию.
func WithIgnoreFunc(fn func(*http.Request) bool) Option {
	return func(c *config) {
		c.ignore = fn
	}
}

// ignorePaths строит предикат точного совпадения по множеству путей.
func ignorePaths(paths []string) func(*http.Request) bool {
	if len(paths) == 0 {
		return nil
	}
	set := make(map[string]struct{}, len(paths))
	for _, p := range paths {
		set[p] = struct{}{}
	}
	return func(r *http.Request) bool {
		_, ok := set[r.URL.Path]
		return ok
	}
}
