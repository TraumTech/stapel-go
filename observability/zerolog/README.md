# observabilityzerolog

Адаптер `slog` (zerolog) к интерфейсу `observability.Logger`.

## Использование

```go
import (
    "github.com/TraumTech/stapel-go/observability/zerolog"
)

log, _ := corelogger.NewLogger(corelogger.Config{
    Level:        corelogger.InfoLevel,
    EncodingType: corelogger.EncodingJSON,
    ServiceName:  "my-service",
})

logger := observabilityzerolog.New(log)
```

## Маппинг типов Field

| `observability.Field` тип | zerolog тип             |
|---------------------------|-------------------------|
| `string`                  | `corelogger.String`     |
| `int`                     | `corelogger.Int`        |
| `int64`                   | `corelogger.Int64`      |
| `float64`                 | `corelogger.Float64`    |
| `bool`                    | `corelogger.Bool`       |
| `error`                   | `corelogger.Err`        |
| `time.Duration`           | `corelogger.Duration`   |
| другие                    | `fmt.Sprint` → `String` |
