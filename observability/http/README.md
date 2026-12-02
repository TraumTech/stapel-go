# observabilityhttp

HTTP middleware для полной observability: metadata extraction, логирование, метрики, трассировка.

## Установка

```go
import "github.com/TraumTech/stapel-go/observability/http"
```

## Использование

### Комбинированный middleware

```go
obs := observability.New(serviceName, env, logger, metrics, tracer)
mw := observabilityhttp.NewMiddleware(obs)

// Сервер — стандартный http.Handler middleware pattern
handler = mw.Handler(handler)

// Клиент — обёртка RoundTripper
client := &http.Client{
    Transport: mw.Transport(http.DefaultTransport),
}
```

### Настройка уровня логирования успешных запросов

По умолчанию успешные запросы (status < 500) логируются с уровнем `Debug`. Уровень можно изменить через переменную окружения или опцию:

```bash
export OBSERVABILITY_HTTP_SUCCESS_LOG_LEVEL=INFO
```

```go
mw := observabilityhttp.NewMiddleware(obs,
    observabilityhttp.WithSuccessLogLevel(observability.LevelInfo),
)
```

Приоритет: опция > `OBSERVABILITY_HTTP_SUCCESS_LOG_LEVEL` > `Debug`.

### Игнорирование запросов

Для служебных эндпоинтов можно полностью отключить наблюдаемость — по таким
запросам не собираются логи, метрики и трассировки, обработчик вызывается напрямую.

По умолчанию игнорируются (точное совпадение `r.URL.Path`):
`/health`, `/healthz`, `/ready`, `/readyz`, `/live`, `/livez`, `/metrics`.

Заменить набор путей:

```go
mw := observabilityhttp.NewMiddleware(obs,
    observabilityhttp.WithIgnoredPaths("/health", "/metrics", "/internal/ping"),
)
```

Произвольный предикат:

```go
mw := observabilityhttp.NewMiddleware(obs,
    observabilityhttp.WithIgnoreFunc(func(r *http.Request) bool {
        return strings.HasPrefix(r.URL.Path, "/internal/")
    }),
)
```

Отключить игнорирование полностью (наблюдать все запросы) — `WithIgnoredPaths()`
без аргументов.

### Отдельные middleware

Каждый middleware можно использовать по отдельности:

```go
logging := observabilityhttp.NewLoggingMiddleware(obs)
metrics := observabilityhttp.NewMetricsMiddleware(obs)
tracing := observabilityhttp.NewTracingMiddleware(obs)
metadata := observabilityhttp.NewMetadataMiddleware()
recovery := observabilityhttp.NewRecoveryMiddleware(obs)
```

### Клиентский Transport напрямую

```go
transport := observabilityhttp.NewTransport(obs, http.DefaultTransport)
client := &http.Client{Transport: transport}
```

Если `base` равен `nil`, используется `http.DefaultTransport`.

### Кардинальность лейбла path (клиент)

В лейбл `path` клиентских метрик и в имя спана идёт **нормализованный** путь:
ID-подобные сегменты (числа, UUID, hex от 16 символов) заменяются на `:id`,
чтобы пути вида `/bookings/3f2a…/items/42` не порождали новую серию Prometheus
на каждый идентификатор:

```
/bookings/3f2a0c9e-…-9c0d1e2f3a4b/items/42 → /bookings/:id/items/:id
```

В лог-поле `http.path` всегда пишется исходный путь.

Если известен шаблон маршрута внешнего API, задайте его явно через контекст
запроса:

```go
ctx = observabilityhttp.WithPathLabel(ctx, "/bookings/{uuid}")
req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
resp, _ := client.Do(req)
```

Заданный шаблон имеет приоритет над автоматическим маскированием.

## Компоненты

| Файл                 | Описание                                                                                                                                                        |
|----------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `response_writer.go` | Обёртка `http.ResponseWriter` для перехвата status code                                                                                                         |
| `metadata.go`        | Извлечение `correlation_id`, `request_id`, `client_order_uuid`, `client_domain` из HTTP заголовков в контекст; пропагация полей контекста в исходящие заголовки |
| `logging.go`         | Структурированное логирование запросов с полями `http.method`, `http.path`, `http.status_code`, `http.duration`                                                 |
| `metrics.go`         | Серверные счётчики и гистограммы: `http_server_requests_total`, `http_server_request_duration_seconds`                                                          |
| `tracing.go`         | Создание спанов вида `"METHOD /path"` с `SpanKindServer`                                                                                                        |
| `recovery.go`        | Перехват паник обработчиков: лог со стек-трейсом + 500, если ответ ещё не начат                                                                                  |
| `middleware.go`      | Комбинированный middleware, объединяющий все компоненты                                                                                                         |
| `transport.go`       | Клиентская обёртка `http.RoundTripper` с трассировкой, метриками и логированием                                                                                 |

## Порядок выполнения (сервер)

Middleware применяются в порядке: **metadata** -> **tracing** -> **logging** -> **metrics** -> **recovery** (recovery — внутреннее звено, ближайшее к обработчику).

### Recovery

Паника обработчика перехватывается, логируется со стек-трейсом (`http handler panic recovered`, поля `http.method`, `http.path`, `http.route`, `panic`, `stack`) и, если ответ ещё не начат, клиенту отдаётся `500`. Поскольку recovery стоит внутренним звеном, сбой попадает в спан, лог и метрику со `status_code=500`, как обычная ошибка. Дополнительно инкрементируется отдельный счётчик `controller_panics_recovered_total{controller="http", method}` (method = шаблон роута), отделяющий паники от штатных `500`. Если обработчик уже начал писать ответ, статус-строку перезаписать нельзя — паника всё равно логируется, а в метрику попадает реально отправленный код. Паника значением `http.ErrAbortHandler` (штатный способ прервать обработчик) не перехватывается, а пробрасывается дальше — её обрабатывает сам `net/http`. Игнорируемые пути (`WithIgnoredPaths`/health/metrics) минуют всю цепочку, включая recovery.

## Извлечение заголовков

Для каждого поля проверяются два варианта заголовков (snake_case и X-Header-Case):

| Поле контекста | Заголовки |
|----------------|-----------|
| `correlation_id` | `correlation_id`, `X-Correlation-Id` |
| `request_id` | `request_id`, `X-Request-Id` |
| `client_order_uuid` | `client_order_uuid`, `X-Client-Order-Uuid` |
| `client_domain` | `client_domain`, `X-Client-Domain` |

## Метрики

### Серверные

| Метрика | Тип | Labels |
|---------|-----|--------|
| `http_server_requests_total` | Counter | `method`, `path`, `status_code` |
| `http_server_request_duration_seconds` | Histogram | `method`, `path`, `status_code` |

### Клиентские

| Метрика | Тип | Labels |
|---------|-----|--------|
| `http_client_requests_total` | Counter | `method`, `path`, `status_code` |
| `http_client_request_duration_seconds` | Histogram | `method`, `path`, `status_code` |

### Паники

| Метрика | Тип | Labels |
|---------|-----|--------|
| `controller_panics_recovered_total` | Counter | `controller`, `method` |

Общий для всех SDK счётчик перехваченных recovery паник (`controller="http"`, `method` = шаблон роута). Отделяет паники от штатных `500` в `http_server_requests_total`.

Buckets гистограмм: `{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}`

## Логирование

- Серверное: `status < 500` -> `Debug` ("http server request completed"), `status >= 500` -> `Error` ("http server request failed"). Уровень успешных запросов настраивается через `OBSERVABILITY_HTTP_SUCCESS_LOG_LEVEL` или `WithSuccessLogLevel`.
- Клиентское: успех -> `Info` ("http client request completed"), ошибка -> `Error` ("http client request failed")
