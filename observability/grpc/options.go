package observabilitygrpc

import (
	"github.com/TraumTech/stapel-go/observability"
)

// defaultIgnoredMethods — служебные gRPC-методы, для которых по умолчанию не
// собираются логи, метрики и трассировки (health-check и server reflection).
// Сверка идёт по точному совпадению полного имени метода ("/package.Service/Method").
var defaultIgnoredMethods = []string{
	"/grpc.health.v1.Health/Check",
	"/grpc.health.v1.Health/Watch",
	"/grpc.reflection.v1.ServerReflection/ServerReflectionInfo",
	"/grpc.reflection.v1alpha.ServerReflection/ServerReflectionInfo",
}

// config — общая конфигурация интерсепторов: уровень логирования успешных
// запросов и предикат игнорирования.
type config struct {
	successLevel observability.Level
	ignore       func(fullMethod string) bool
}

// Option конфигурирует интерсепторы.
type Option func(*config)

// LoggingOption — устаревший псевдоним Option, оставлен для обратной
// совместимости.
//
// Deprecated: используйте Option.
type LoggingOption = Option

// newConfig применяет значения по умолчанию, затем переданные опции.
// По умолчанию: уровень успешных логов из окружения, игнор defaultIgnoredMethods.
func newConfig(opts ...Option) config {
	c := config{
		successLevel: successLogLevelFromEnv(),
		ignore:       ignoreMethods(defaultIgnoredMethods),
	}
	for _, opt := range opts {
		opt(&c)
	}
	return c
}

// WithSuccessLogLevel задаёт уровень логирования успешных запросов.
// Приоритет: опция > OBSERVABILITY_GRPC_SUCCESS_LOG_LEVEL > DEBUG.
func WithSuccessLogLevel(level observability.Level) Option {
	return func(c *config) {
		c.successLevel = level
	}
}

// WithIgnoredMethods задаёт набор полных имён методов ("/package.Service/Method"),
// для которых полностью отключаются логи, метрики и трассировки. Заменяет набор
// по умолчанию. Вызов без аргументов отключает игнорирование (наблюдаются все
// методы).
func WithIgnoredMethods(methods ...string) Option {
	return func(c *config) {
		c.ignore = ignoreMethods(methods)
	}
}

// WithIgnoreFunc задаёт произвольный предикат игнорирования по полному имени
// метода. Если fn возвращает true — вызов не наблюдается. Заменяет набор по
// умолчанию.
func WithIgnoreFunc(fn func(fullMethod string) bool) Option {
	return func(c *config) {
		c.ignore = fn
	}
}

// ignoreMethods строит предикат точного совпадения по множеству методов.
func ignoreMethods(methods []string) func(string) bool {
	if len(methods) == 0 {
		return nil
	}
	set := make(map[string]struct{}, len(methods))
	for _, m := range methods {
		set[m] = struct{}{}
	}
	return func(method string) bool {
		_, ok := set[method]
		return ok
	}
}
