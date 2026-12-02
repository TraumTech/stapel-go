# observabilitygrpc

gRPC интерсепторы для полной observability: metadata extraction, логирование, метрики, трассировка.

## Установка

```go
import "github.com/TraumTech/stapel-go/observability/grpc"
```

## Использование

### Комбинированный интерсептор

```go
obs := observability.New(serviceName, env, logger, metrics, tracer)
interceptor := observabilitygrpc.NewInterceptor(obs)

// Сервер
server := grpc.NewServer(
    grpc.UnaryInterceptor(interceptor.UnaryServerInterceptor()),
    grpc.StreamInterceptor(interceptor.StreamServerInterceptor()),
)

// Клиент
conn, err := grpc.Dial(addr,
    grpc.WithUnaryInterceptor(interceptor.UnaryClientInterceptor()),
    grpc.WithStreamInterceptor(interceptor.StreamClientInterceptor()),
)
```

### Настройка уровня логирования успешных запросов

По умолчанию успешные запросы логируются с уровнем `Debug`. Уровень можно изменить через переменную окружения или опцию:

```bash
export OBSERVABILITY_GRPC_SUCCESS_LOG_LEVEL=INFO
```

```go
interceptor := observabilitygrpc.NewInterceptor(obs,
    observabilitygrpc.WithSuccessLogLevel(observability.LevelInfo),
)
```

Приоритет: опция > `OBSERVABILITY_GRPC_SUCCESS_LOG_LEVEL` > `Debug`.

### Игнорирование методов

Для служебных методов можно полностью отключить наблюдаемость — по таким
вызовам не собираются логи, метрики и трассировки, обработчик вызывается напрямую.
Работает и на сервере, и на клиенте.

По умолчанию игнорируются (точное совпадение полного имени метода) health-check
и server reflection:
`/grpc.health.v1.Health/Check`, `/grpc.health.v1.Health/Watch`,
`/grpc.reflection.v1.ServerReflection/ServerReflectionInfo`,
`/grpc.reflection.v1alpha.ServerReflection/ServerReflectionInfo`.

Заменить набор методов:

```go
interceptor := observabilitygrpc.NewInterceptor(obs,
    observabilitygrpc.WithIgnoredMethods("/grpc.health.v1.Health/Check"),
)
```

Произвольный предикат:

```go
interceptor := observabilitygrpc.NewInterceptor(obs,
    observabilitygrpc.WithIgnoreFunc(func(fullMethod string) bool {
        return strings.HasPrefix(fullMethod, "/grpc.health.")
    }),
)
```

Отключить игнорирование полностью (наблюдать все методы) — `WithIgnoredMethods()`
без аргументов.

### Отдельные интерсепторы

Каждый интерсептор можно использовать по отдельности:

```go
logging := observabilitygrpc.NewLoggingInterceptor(obs)
metrics := observabilitygrpc.NewMetricsInterceptor(obs)
tracing := observabilitygrpc.NewTracingInterceptor(obs)
metadata := observabilitygrpc.NewMetadataInterceptor()
recovery := observabilitygrpc.NewRecoveryInterceptor(obs)
```

## Компоненты

| Файл               | Описание                                                                                                                                                     |
|--------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `metadata.go`      | Извлечение `correlation_id`, `request_id`, `client_order_uuid`, `client_domain` из gRPC metadata в контекст; пропагация полей контекста в исходящую metadata |
| `logging.go`       | Структурированное логирование запросов с полями `grpc.method`, `grpc.code`, `grpc.duration`                                                                  |
| `metrics.go`       | Счётчики и гистограммы: `grpc_server_handled_total`, `grpc_server_handling_seconds`, `grpc_client_handled_total`, `grpc_client_handling_seconds`             |
| `tracing.go`       | Создание спанов для серверных (SpanKindServer) и клиентских (SpanKindClient) вызовов                                                                         |
| `recovery.go`      | Перехват паник серверных обработчиков: лог со стек-трейсом + `codes.Internal` (только серверная сторона)                                                      |
| `chain.go`         | Вспомогательные функции для объединения нескольких интерсепторов в цепочку                                                                                   |
| `observability.go` | Комбинированный интерсептор, объединяющий все компоненты                                                                                                     |

## Порядок выполнения

Интерсепторы применяются в порядке: **metadata** -> **tracing** -> **logging** -> **metrics** -> **recovery** (recovery — внутреннее звено, ближайшее к обработчику).

### Recovery

На серверной стороне паника обработчика перехватывается, логируется со стек-трейсом (`grpc handler panic recovered`, поля `grpc.method`, `panic`, `stack`) и превращается в ошибку `codes.Internal` с обобщённым сообщением `internal server error` (детали паники клиенту не раскрываются). Поскольку recovery стоит внутренним звеном, сбой попадает в спан, лог и метрику с `grpc_code=Internal`, как обычная ошибка. Дополнительно инкрементируется отдельный счётчик `controller_panics_recovered_total{controller="grpc", method}` — он отделяет паники (баг в коде) от штатных ошибок в общем потоке `Internal`. Игнорируемые методы (`WithIgnoredMethods`/health/reflection) минуют всю цепочку, включая recovery, — для них действует встроенная защита от паник самого gRPC-сервера.

## Метрики

| Метрика                        | Тип       | Labels                     |
|--------------------------------|-----------|----------------------------|
| `grpc_server_handled_total`    | Counter   | `grpc_method`, `grpc_code` |
| `grpc_server_handling_seconds` | Histogram | `grpc_method`, `grpc_code` |
| `grpc_client_handled_total`    | Counter   | `grpc_method`, `grpc_code` |
| `grpc_client_handling_seconds` | Histogram | `grpc_method`, `grpc_code` |
| `controller_panics_recovered_total`       | Counter   | `controller`, `method`      |

`controller_panics_recovered_total` — общий для всех SDK счётчик перехваченных recovery паник (`controller="grpc"`, `method` = полное имя gRPC-метода).

Buckets гистограмм: `{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}`
