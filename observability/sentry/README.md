# observabilitysentry

Отправка ошибок и хлебных крошек из логов `observability.Logger` в [Sentry](https://sentry.io).

Интеграция — декоратор логгера: оборачивает базовый `observability.Logger` и на каждое событие логирования
дополнительно сообщает в Sentry. Сам факт логирования делегируется внутреннему логгеру без изменений.

## Поведение

| Уровень лога                             | Действие в Sentry                                                               |
|------------------------------------------|---------------------------------------------------------------------------------|
| `>= CaptureLevel` (по умолчанию `Error`) | Событие: `CaptureException` (если в полях есть `error`), иначе `CaptureMessage` |
| `Fatal`                                  | Событие уровня `fatal` + `Flush` **до** выхода процесса                         |
| `>= BreadcrumbLevel` и `< CaptureLevel`  | Breadcrumb (прикрепится к следующему событию)                                   |
| `< BreadcrumbLevel`                      | Игнорируется                                                                    |

Известные ключи полей (`service`, `environment`, `component`, `trace_id`, `span_id`) уходят в Sentry как индексируемые **теги**,
остальные — в **extra**. Поле `error` уходит в exception.

## Через stapelobservability (рекомендуется)

```go
obs, err := stapelobservability.New(
    stapelobservability.WithSentry(), // опции декоратора необязательны
)
```

Активируется переменными окружения:

| ENV                            | Описание                                                   | По умолчанию |
|--------------------------------|------------------------------------------------------------|--------------|
| `OBSERVABILITY_SENTRY_DSN`     | DSN проекта Sentry. Пустой — интеграция выключена (no-op). | —            |
| `OBSERVABILITY_SENTRY_ENABLED` | Включение интеграции (`true`/`false`).                     | `true`       |

Декоратор ставится **самым внутренним** логгером, поэтому видит весь обогащённый контекст
(service, environment, trace_id и т.д.) и объект ошибки. `Init` и `Flush` подключены к жизненному циклу
Observer (`Run`/graceful shutdown). `Environment` берётся из Observer.

## Standalone

```go
flush, err := observabilitysentry.Init(observabilitysentry.Config{
    DSN:         os.Getenv("SENTRY_DSN"),
    Environment: "production",
    Release:     "1.2.3", // опционально: release tracking в Sentry
})
defer flush(ctx)

logger = observabilitysentry.WrapLogger(logger,
    observabilitysentry.WithCaptureLevel(observability.LevelError),
    observabilitysentry.WithBreadcrumbLevel(observability.LevelInfo),
)
```

`WrapLogger` должен оборачивать **базовый** логгер (быть самым внутренним), чтобы видеть поля,
добавленные обогащающими обёртками выше по цепочке.

## Hub и контекст

Hub берётся из контекста (`sentry.GetHubFromContext`) с фолбэком на `sentry.CurrentHub()`. Если Sentry
не инициализирован (нет `Init` или пустой DSN), декоратор работает как pass-through без накладных расходов.

`Init` с непустым DSN регистрирует `observability.ContextEnricher`, клонирующий Hub на каждый входящий
запрос — серверные middleware `observabilityhttp` и `observabilitygrpc` применяют его автоматически.
Поэтому breadcrumbs конкурентных запросов не смешиваются: событие уносит в Sentry только хлебные
крошки своего запроса. Сами транспортные модули при этом от sentry-go не зависят — они вызывают
нейтральный хук ядра `observability.EnrichRequestContext`.

## Конфигурация

| Опция                        | Описание                                 | По умолчанию |
|------------------------------|------------------------------------------|--------------|
| `WithCaptureLevel(level)`    | Минимальный уровень для отправки события | `LevelError` |
| `WithBreadcrumbLevel(level)` | Минимальный уровень для breadcrumb       | `LevelInfo`  |
| `WithFlushTimeout(d)`        | Таймаут flush при Fatal                  | `2s`         |

`Config.Release` задаёт версию приложения для release tracking (группировка событий
по релизам, regression-детект). При использовании `stapelobservability` заполняется
автоматически из `WithAppVersion`; альтернатива — нативный `SENTRY_RELEASE`
(используется sentry-go, если `Release` пуст).
