# observability

Подмодуль [Stapel Go SDK](../README.md).

Библиотека observability для Go-сервисов. Предоставляет единый интерфейс для логирования, метрик и трассировки с
возможностью подключения различных реализаций.

## Архитектура

```
observability/        # интерфейсы (пакет observability)
├── apitest/          # mock-реализации для тестирования
├── stapel/           # stapelobservability — Observer по правилам платформы Stapel
├── zerolog/          # observabilityzerolog — Logger → zerolog
├── prometheus/       # observabilityprometheus — Metrics → Prometheus
├── otel/             # observabilityotel — Tracer → OpenTelemetry
├── grpc/             # observabilitygrpc — gRPC интерсепторы
├── http/             # observabilityhttp — HTTP middleware
├── mongo/            # observabilitymongo — MongoDB monitor (mongo-driver v1)
├── mongov2/          # observabilitymongov2 — MongoDB monitor (mongo-driver/v2)
├── pgx/              # observabilitypgx — PostgreSQL tracer (pgx/v5)
├── redis/            # observabilityredis — Redis hook (go-redis/v9)
├── franzgo/          # observabilityfranzgo — Kafka producer/consumer + hooks (franz-go)
├── kafkago/          # observabilitykafkago — Kafka producer/consumer + stats (kafka-go)
├── river/            # observabilityriver — River job queue middleware (riverqueue)
├── sentry/           # observabilitysentry — ошибки/breadcrumbs из логов → Sentry
└── integration/      # интеграционные тесты (testcontainers)
```

Каждый каталог — отдельный Go-модуль со своим `go.mod`, что позволяет подключать только нужные зависимости.
Имя пакета длиннее имени каталога, чтобы не пересекаться с именами самих библиотек (`grpc`, `pgx`, `redis`).

## Быстрый старт

```go
ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
defer cancel()

obs, err := stapelobservability.New()
go obs.Run(ctx)

obs.Info(ctx, "server started")
```

Имя сервиса и окружение конструктор берёт из переменных платформы
(`STAPEL_SERVICE`, `STAPEL_ENVIRONMENT`). Вне платформы имя сервиса задаётся
опцией `stapelobservability.WithServiceName`, окружение — `WithEnvironment`
(по умолчанию `local`).

Подробнее — [stapelobservability](stapel/README.md).

## Интерфейсы

### Observer

```go
type Observer interface {
    Logger
    Metrics
    Tracer
    Run(ctx context.Context) error
    ServiceName() string
    Environment() string
    WithLogField(key string, val any) Observer
    WithLogFields(m map[string]any) Observer
    WithTraceField(key string, val any) Observer
    WithTraceFields(m map[string]any) Observer
    WithField(key string, val any) Observer
    WithFields(m map[string]any) Observer
    WithComponent(name string) Observer
}
```

Observer встраивает Logger, Metrics и Tracer — все их методы доступны напрямую:

```go
obs.Info(ctx, "started")                        // Logger
obs.Counter("requests_total")                   // Metrics
ctx, span := obs.Start(ctx, "operation")        // Tracer
```

### Logger

```go
type Logger interface {
    Debug(ctx context.Context, msg string, fields ...Field)
    Info(ctx context.Context, msg string, fields ...Field)
    Warn(ctx context.Context, msg string, fields ...Field)
    Error(ctx context.Context, msg string, fields ...Field)
    Fatal(ctx context.Context, msg string, fields ...Field)
    // + форматированные варианты: Debugf, Infof, Warnf, Errorf, Fatalf
    Log(ctx context.Context, level Level, msg string, fields ...Field)
    Logf(ctx context.Context, level Level, format string, args ...any)
    WithLogHook(hook LogHook) Logger
}
```

### Metrics

```go
type Metrics interface {
    Counter(name string, opts ...MetricOption) Counter
    Gauge(name string, opts ...MetricOption) Gauge
    Histogram(name string, opts ...MetricOption) Histogram
}
```

### Tracer

```go
type Tracer interface {
    Start(ctx context.Context, name string, opts ...SpanOption) (context.Context, Span)
}
```

### Field

```go
type Field interface {
    Key() string
    Value() any
}
```

Создание через конструкторы: `String`, `Int`, `Int64`, `Float64`, `Bool`, `Duration`, `Err`, `Any`.

## Опции инициализации

`stapelobservability.New` принимает опции для конфигурации при создании:

```go
obs, err := stapelobservability.New(
    stapelobservability.WithField("version", "1.2.3"),
    stapelobservability.WithFields(map[string]any{"dc": "msk", "pod": podName}),
    stapelobservability.WithLogHook(userctx.Hook),
)
```

- `WithField` / `WithFields` — добавляют поля к логам и трейсам
- `WithLogHook` — добавляет хук, вызываемый при каждом событии логирования

## Координаты выкатки

Платформа кладёт в каждый выкатанный процесс координаты его исполнения
(`STAPEL_CLUSTER`, `STAPEL_NAMESPACE`, `STAPEL_NODE`, `STAPEL_POD`; прежние
`PAAS_*` читаются, если новых нет — см. DEP-21).
`stapelobservability.New` читает их сам и подписывает телеметрию без
настройки в сервисе:

- **метрики** — метки `cluster` и `node` на каждой серии экспозиции, включая
  runtime-метрики (`go_*`, `process_*`); namespace и под к сериям приклеивает
  сам сбор метрик, поэтому процесс их не эмитит;
- **трассы** — атрибуты ресурса `k8s.cluster.name`, `k8s.namespace.name`,
  `k8s.node.name`, `k8s.pod.name` (семантические конвенции OTel);
- **логи** — поля `cluster`, `namespace`, `node`, `pod` в каждой записи.

Переменные не заданы (локальный запуск, CI, CLI) — подписи нет, поведение
прежнее.

## Обогащение полями

Все методы обогащения живут на Observer и возвращают новый Observer:

| Метод               | Обогащает                      |
|---------------------|--------------------------------|
| `WithLogField(s)`   | только логи                    |
| `WithTraceField(s)` | только трейсы                  |
| `WithField(s)`      | и логи, и трейсы               |
| `WithComponent`     | `WithField("component", name)` |

```go
// Обогатить и логи, и трейсы
obs = obs.WithField("version", "1.2.3")
obs.Info(ctx, "started")                     // лог содержит version=1.2.3
ctx, span := obs.Start(ctx, "op")           // span attribute: version=1.2.3

// Обогатить только логи
obs = obs.WithLogField("request_id", "abc-123")
obs.Info(ctx, "handled")                     // лог содержит request_id

// Обогатить только трейсы
obs = obs.WithTraceField("deployment", "canary")
ctx, span := obs.Start(ctx, "op")           // span attribute: deployment=canary
```

Logger и Tracer остаются минимальными интерфейсами без методов обогащения.

## Log Hooks

`LogHook` позволяет добавлять поля к каждой записи лога. Хук вызывается при каждом событии логирования и возвращает дополнительные `Field`, которые будут добавлены к записи.

```go
type LogHook interface {
    OnLog(ctx context.Context, level Level, msg string) []Field
}
```

Хуки можно подключить двумя способами:
- При инициализации через `stapelobservability.WithLogHook(hook)` — применяется ко всем логам observer'а
- На лету через `obs.WithLogHook(hook)` — возвращает новый Logger с хуком

### Готовый хук для пользовательского контекста

Определите ключи контекста и хук в отдельном файле, затем подключите при инициализации:

```go
// internal/userctx/userctx.go
package userctx

import (
    "context"

    "github.com/TraumTech/stapel-go/observability"
)

type ctxKey struct{}

func WithUserID(ctx context.Context, userID string) context.Context {
    return context.WithValue(ctx, ctxKey{}, userID)
}

func fromCtx(ctx context.Context) string {
    s, _ := ctx.Value(ctxKey{}).(string)
    return s
}

// Hook добавляет user_id к каждой записи лога.
var Hook = observability.LogHookFunc(func(ctx context.Context, _ observability.Level, _ string) []observability.Field {
    if userID := fromCtx(ctx); userID != "" {
        return []observability.Field{observability.String("user_id", userID)}
    }
    return nil
})
```

```go
// main.go
obs, _ := stapelobservability.New(
    stapelobservability.WithLogHook(userctx.Hook),
)

ctx = userctx.WithUserID(ctx, "u-123")
obs.Info(ctx, "order created") // {"msg":"order created","user_id":"u-123",...}
```

### Счётчик ошибок

```go
errorCounter := obs.Counter("log_errors_total")

hook := observability.LogHookFunc(func(ctx context.Context, level observability.Level, msg string) []observability.Field {
    if level == observability.LevelError {
        errorCounter.Inc(ctx)
    }
    return nil
})

log := obs.WithLogHook(hook)
```

### Несколько хуков

При инициализации:

```go
obs, _ := stapelobservability.New(
    stapelobservability.WithLogHook(auditHook),
    stapelobservability.WithLogHook(metricsHook),
)
```

Или цепочкой на лету:

```go
log := obs.WithLogHook(auditHook).WithLogHook(metricsHook)
```

## WithComponent

`WithComponent` — сокращение для `WithField("component", name)`. Возвращает Observer, в котором логгер обогащён полем `component`, а трейсер добавляет атрибут `component` к каждому спану:

```go
authObs := obs.WithComponent("auth")
authObs.Info(ctx, "login attempt") // {"msg":"login attempt","component":"auth",...}

ctx, span := authObs.Start(ctx, "verify-token") // span attributes: component=auth
```

## Контекст и metadata

Библиотека автоматически пропагирует через контекст следующие поля:

| Поле                | HTTP заголовки                             |
|---------------------|--------------------------------------------|
| `correlation_id`    | `correlation_id`, `X-Correlation-Id`       |
| `request_id`        | `request_id`, `X-Request-Id`               |
| `client_order_uuid` | `client_order_uuid`, `X-Client-Order-Uuid` |
| `client_domain`     | `client_domain`, `X-Client-Domain`         |

Поля автоматически:

- извлекаются из входящих gRPC metadata / HTTP заголовков в контекст
- добавляются в каждую запись лога через `ctxLogger`
- пропагируются в исходящие gRPC metadata / HTTP заголовки при клиентских вызовах

### ContextEnricher

`RegisterContextEnricher` регистрирует функцию, которую серверные middleware
(`observabilityhttp`, `observabilitygrpc`) применяют к контексту каждого входящего
запроса через `EnrichRequestContext`. Это позволяет SDK-модулям заводить
request-scoped состояние без зависимости транспортных модулей от их библиотек:
например, `observabilitysentry.Init` так клонирует Sentry Hub на каждый запрос.
Enricher должен быть идемпотентным — цепочка может вызываться для запроса повторно.

## SDK

| Пакет                     | Описание                                | Документация                                    |
|---------------------------|-----------------------------------------|-------------------------------------------------|
| `stapelobservability`     | Observer по правилам платформы Stapel   | [README](stapel/README.md)                      |
| `observabilityzerolog`    | Logger на основе zerolog                | [README](zerolog/README.md)    |
| `observabilityprometheus` | Metrics на основе Prometheus            | [README](prometheus/README.md) |
| `observabilityotel`       | Tracer на основе OpenTelemetry          | [README](otel/README.md)       |
| `observabilitygrpc`       | gRPC интерсепторы                       | [README](grpc/README.md)       |
| `observabilityhttp`       | HTTP middleware                         | [README](http/README.md)       |
| `observabilitymongo`      | MongoDB monitor (mongo-driver v1)       | [README](mongo/README.md)      |
| `observabilitymongov2`    | MongoDB monitor (mongo-driver/v2)       | [README](mongov2/README.md)    |
| `observabilitypgx`        | PostgreSQL tracer (pgx/v5)              | [README](pgx/README.md)        |
| `observabilityredis`      | Redis hook (go-redis/v9)                | [README](redis/README.md)      |
| `observabilityfranzgo`    | Kafka producer/consumer (franz-go)      | [README](franzgo/README.md)    |
| `observabilitykafkago`    | Kafka producer/consumer (kafka-go)      | [README](kafkago/README.md)    |
| `observabilityriver`      | River job queue middleware (riverqueue) | [README](river/README.md)      |
| `observabilitysentry`     | Ошибки/breadcrumbs из логов → Sentry    | [README](sentry/README.md)     |
