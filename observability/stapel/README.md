# stapelobservability

Observer со стандартными реализациями: zerolog логгер, Prometheus метрики, OpenTelemetry трейсер (OTLP gRPC).

## Использование

```go
import "github.com/TraumTech/stapel-go/observability/stapel"

ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
defer cancel()

obs, err := stapelobservability.New()
go obs.Run(ctx)
```

Имя сервиса, окружение и координаты выкатки берутся из переменных, которые
платформа кладёт в под (`STAPEL_SERVICE`, `STAPEL_ENVIRONMENT`,
`STAPEL_CLUSTER`, `STAPEL_NAMESPACE`, `STAPEL_NODE`, `STAPEL_POD`). Вне
платформы имя сервиса обязательно задаётся опцией, иначе `New` вернёт
`ErrServiceNameRequired`; окружение без опции — `local`:

```go
obs, err := stapelobservability.New(
    stapelobservability.WithServiceName("my-service"),
    stapelobservability.WithEnvironment("dev"),
)
```

С явной конфигурацией:

```go
obs, err := stapelobservability.New(
    stapelobservability.WithLogLevel(observability.LevelDebug),
    stapelobservability.WithLogEncoding(observability.LogEncodingPlain),
    stapelobservability.WithTraceSampleRate(0.1), // 10% трассировок
    stapelobservability.WithTracer(otelTracer),
    stapelobservability.WithMetricsPort("9090"),
)
```

## Переменные окружения

Приоритет: опция > переменная окружения > значение по умолчанию.

| Переменная                                | Описание                                               | По умолчанию     |
|-------------------------------------------|--------------------------------------------------------|------------------|
| `OBSERVABILITY_LOG_LEVEL`                 | Уровень логирования (`DEBUG`, `INFO`, `WARN`, `ERROR`) | `INFO`           |
| `OBSERVABILITY_LOG_ENCODING`              | Формат логов (`JSON`, `PLAIN`)                         | `JSON`           |
| `OBSERVABILITY_METRICS_PORT`              | Порт Prometheus HTTP сервера                           | `8003`           |
| `OBSERVABILITY_METRICS_PATH`              | Путь endpoint метрик                                   | `/metrics`       |
| `OBSERVABILITY_METRICS_NATIVE_HISTOGRAMS` | Native histograms для гистограмм (`true`/`false`)      | `false`          |
| `OBSERVABILITY_METRICS_VM_HISTOGRAMS`     | Гистограммы в формате VictoriaMetrics — vmrange-бакеты вместо классических `le` (`true`/`false`) | `false`          |
| `OBSERVABILITY_TRACE_SAMPLE_RATE`         | Доля сэмплирования трассировок (`0.0`–`1.0`)           | `1.0`            |
| `OBSERVABILITY_OTLP_GRPC_ENDPOINT`        | Адрес OTLP gRPC collector                              | `localhost:4317` |
| `OBSERVABILITY_OTLP_GRPC_INSECURE`        | Отключить TLS (`true`)                                 | —                |
| `OBSERVABILITY_OTLP_GRPC_HEADERS`         | Заголовки (`key=value,key2=value2`)                    | —                |

Если `OBSERVABILITY_OTLP_GRPC_*` не заданы, exporter использует стандартные OTel env vars (`OTEL_EXPORTER_OTLP_*`) как fallback.

## Сэмплирование трассировок

Используется `ParentBased(TraceIDRatioBased(rate))`:
- Входящие трейсы наследуют решение родительского сервиса
- Для корневых спанов (без родителя) применяется `TraceIDRatioBased` с указанной долей

При `rate=0.1` примерно 10% корневых трейсов будут записаны. Дочерние спаны всегда следуют решению родителя.

## Lifecycle

- `New()` — только конфигурирует компоненты, без запуска фоновых сервисов
- `Run(ctx)` — запускает Prometheus HTTP сервер в горутине; при завершении ctx автоматически останавливает сервер и TracerProvider

## Создание Observer вручную

Если стандартные реализации не подходят, можно собрать Observer из компонентов:

```go
import (
    "github.com/TraumTech/stapel-go/observability"
    "github.com/TraumTech/stapel-go/observability/zerolog"
    "github.com/TraumTech/stapel-go/observability/prometheus"
    "github.com/TraumTech/stapel-go/observability/otel"
)

logger := observabilityzerolog.New(zerologInstance)
metrics := observabilityprometheus.New(prometheus.DefaultRegisterer)
tracer := observabilityotel.New(otelTracer)

obs := observability.New("my-service", "production", logger, metrics, tracer)
```
