# observabilityotel

Адаптер OpenTelemetry к интерфейсу `observability.Tracer`.

## Использование

```go
import (
    "go.opentelemetry.io/otel/trace"
    "github.com/TraumTech/stapel-go/observability/otel"
)

tracer := observabilityotel.New(otelTracer)
```

## Маппинг

| observability     | OpenTelemetry          |
|-------------------|------------------------|
| `SpanKindClient`  | `trace.SpanKindClient` |
| `SpanKindServer`  | `trace.SpanKindServer` |
| `SpanStatusOK`    | `codes.Ok`             |
| `SpanStatusError` | `codes.Error`          |
| `Field` атрибуты  | `attribute.KeyValue`   |

Типы атрибутов (`string`, `int`, `int64`, `float64`, `bool`) маппятся напрямую в OTel attribute types. `time.Duration` и остальные конвертируются через `fmt.Sprint` в строку.
