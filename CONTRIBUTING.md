# Contributing

## Структура проекта

```
stapel-go/                # корневой модуль — пакет stapel: договор о переменных пода
├── observability/        # интерфейсы (Logger, Metrics, Tracer)
│   ├── apitest/          # mock-реализации для тестирования
│   ├── stapel/           # stapelobservability — Observer по правилам платформы
│   ├── zerolog/ prometheus/ otel/ sentry/
│   ├── grpc/ http/ pgx/ redis/ mongo/ mongov2/ franzgo/ kafkago/ river/
│   └── integration/      # интеграционные тесты (testcontainers)
├── postgres/             # stapelpostgres — пул pgx к базе сервиса
├── grpc/                 # stapelgrpc — gRPC-сервер и клиенты к соседям
├── go.work               # Go workspace для мульти-модульной разработки
├── release.sh            # многомодульный релиз
└── tag.sh                # создание git-тегов
```

Каждый каталог с `go.mod` — отдельный Go-модуль.

## Локальная разработка

`go.work` закоммичен в репозиторий — Go резолвит зависимости между модулями локально, без обращения к сети. После клона всё работает сразу.

### Сборка и проверка

```bash
# Все модули
go build ./... ./observability/redis/... ./observability/grpc/... # и т.д.
go vet ./... ./observability/redis/... ./observability/grpc/...

# Один модуль
cd observability/redis && go build ./... && go vet ./...
```

## Добавление интеграции наблюдаемости

Пример: добавление интеграции для Kafka.

### 1. Создать директорию и go.mod

```bash
mkdir observability/franzgo
```

```
# observability/franzgo/go.mod
module github.com/TraumTech/stapel-go/observability/franzgo

go 1.24

require (
    github.com/segmentio/kafka-go v0.4.40
    github.com/TraumTech/stapel-go/observability v0.4.0
)
```

### 2. Имя пакета = observability + имя директории

```go
package observabilityfranzgo
```

Каталог короткий (`observability/franzgo`), а пакет с префиксом — чтобы не пересекаться с именем самой библиотеки
(`grpc`, `pgx`, `redis`). Конструкторы платформы называются `stapel<имя>` (`stapelpostgres`, `stapelgrpc`).

### 3. Структура файлов

Стандартный набор для SDK:

| Файл                                       | Содержимое                    |
|--------------------------------------------|-------------------------------|
| `hook.go` / `middleware.go` / `monitor.go` | Точка входа, конструктор      |
| `tracing.go`                               | Создание спанов               |
| `logging.go`                               | Структурированное логирование |
| `metrics.go`                               | Счётчики и гистограммы        |

Конструктор принимает `observability.Observer` (интерфейс, наследующий `Logger`, `Metrics`, `Tracer`):

```go
func NewHook(obs observability.Observer) *Hook {
    return &Hook{
        logging: newLoggingCollector(obs),
        metrics: newMetricsCollector(obs),
        tracer:  newTracingCollector(obs),
    }
}
```

### 4. Добавить в go.work и в список `INTEGRATIONS` в release.sh

```bash
go work use ./observability/franzgo
```

### 5. Проверить

```bash
cd observability/franzgo && go build ./... && go vet ./...
```

## Версии зависимостей

**Указывайте минимальную совместимую версию** внешней библиотеки, а не последнюю.

Go использует MVS (Minimum Version Selection) — при сборке выбирается максимум из версий, указанных приложением и нашим SDK. Если мы требуем `go-redis v9.7.3`, а у пользователя `v9.6.0`, Go принудительно повысит версию в приложении.

Правила:
- Требуйте минимальную версию, в которой есть нужные вам API
- Проверяйте сборку: `go mod tidy && go build ./...`
- Не обновляйте зависимости без причины

Текущие минимальные версии:

| SDK                     | Зависимость                  | Минимальная версия               |
|-------------------------|------------------------------|----------------------------------|
| observabilityredis      | `go-redis/v9`                | v9.0.2                           |
| observabilitygrpc       | `google.golang.org/grpc`     | v1.60.0                          |
| observabilityprometheus | `prometheus/client_golang`   | v1.20.4                          |
| observabilityotel       | `otel` + `otel/trace`        | v1.21.0                          |
| stapelobservability     | `otlptracegrpc`              | v1.21.0                          |
| observabilitymongo      | `mongo-driver`               | v1.12.0                          |
| observabilitymongov2    | `mongo-driver/v2`            | v2.0.0                           |
| observabilitypgx        | `pgx/v5`                     | v5.0.0                           |
| observabilityfranzgo    | `twmb/franz-go`              | v1.20.7                          |
| observabilitykafkago    | `segmentio/kafka-go`         | v0.4.49                          |
| observabilityriver      | `riverqueue/river/rivertype` | v0.30.2 (последняя на `go 1.24`) |
| observabilitysentry     | `getsentry/sentry-go`        | v0.39.0                          |

## Версионирование и теги

Тег модуля — путь его каталога и версия:

```
v0.4.0                                  # корневой модуль (пакет stapel)
observability/v0.4.0                    # интерфейсы наблюдаемости
observability/redis/v0.4.0              # интеграция
observability/stapel/v0.4.0             # stapelobservability
postgres/v0.4.0                         # stapelpostgres
```

### Релиз всех модулей

Обычный путь — GitHub Release с тегом `vX.Y.Z` на `main`: workflow `release` запускает `release.sh`, который идёт
по слоям зависимостей (корень и `observability` → интеграции → `observability/stapel`, `postgres`, `grpc`),
на каждом слое обновляет `go.mod`, коммитит в `main` и ставит теги модулей.

### Точечный выпуск одной интеграции

```bash
git add -A && git commit -m "fix: observabilityredis duration metric"
./tag.sh observability/redis v0.4.1
git push origin <branch> --tags
```

Изменение интерфейсов в `observability` или пакета `stapel` требует релиза всех модулей.

## Соглашения

### Трассировка
- Используйте `SpanKindClient` для исходящих вызовов (DB, HTTP client, gRPC client)
- Используйте `SpanKindServer` для входящих запросов
- `db.system`, `db.operation` — стандартные атрибуты для баз данных
- Ошибки-не-ошибки (например `redis.Nil`) не должны помечать span как Error

### Логирование
- Успех → `Info`, ошибка → `Error`
- Поля: `db.system`, `db.operation`, `db.duration`, `error`

### Метрики
- Counter `*_total` + Histogram `*_duration_seconds` — стандартная пара
- Labels: `command`/`method`, `status` (`ok`/`error`)
- Buckets: `{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}`
