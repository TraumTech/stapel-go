# observabilitypgx

PostgreSQL tracer для `github.com/jackc/pgx/v5`. Обеспечивает логирование, метрики и трассировку запросов.

Реализует все pgx tracer-интерфейсы: `QueryTracer`, `BatchTracer`, `ConnectTracer`, `PrepareTracer`, `CopyFromTracer`.

## Использование

```go
import (
    "github.com/jackc/pgx/v5"
    "github.com/TraumTech/stapel-go/observability/pgx"
)

tracer := observabilitypgx.NewTracer(obs)

config, _ := pgx.ParseConfig(connString)
config.Tracer = tracer
conn, _ := pgx.ConnectConfig(ctx, config)
```

### Настройка уровня логирования успешных запросов

По умолчанию успешные запросы логируются с уровнем `Debug`. Уровень можно изменить через переменную окружения или опцию:

```bash
export OBSERVABILITY_PGX_SUCCESS_LOG_LEVEL=INFO
```

```go
tracer := observabilitypgx.NewTracer(obs,
    observabilitypgx.WithSuccessLogLevel(observability.LevelInfo),
)
```

Приоритет: опция > `OBSERVABILITY_PGX_SUCCESS_LOG_LEVEL` > `Debug`.

### Отключение записи SQL (db.statement)

Если литералы запросов могут содержать чувствительные данные (PII), запись
текста SQL в спаны и логи можно отключить:

```go
tracer := observabilitypgx.NewTracer(obs,
    observabilitypgx.WithoutStatement(),
)
```

Атрибут/поле `db.statement` при этом не заполняется; `db.operation`, имя
таблицы в имени спана и метрики не меняются.

## Обработка pgx.ErrNoRows

`pgx.ErrNoRows` (в том числе обёрнутый через `%w`) — штатный результат запроса,
а не сбой: такие запросы логируются с уровнем успеха, спан получает статус OK,
в метриках `status="ok"`. Аналогично `redis.Nil` в observabilityredis.

## Трассировка

Создаёт span (`SpanKindClient`) на каждую операцию. Имя спана: `"operation table"` (например `select users`).

Атрибуты: `db.system` (`postgresql`), `db.operation`, `db.statement`, `db.batch.size` (для batch).

## Логирование

| Результат | Уровень               | Сообщение             |
|-----------|------------------------|-----------------------|
| Успех     | Debug (настраивается) | `pgx query completed` |
| Ошибка    | Error                 | `pgx query failed`    |

Уровень успешных запросов настраивается через `OBSERVABILITY_PGX_SUCCESS_LOG_LEVEL` или `WithSuccessLogLevel`.

Поля: `db.system`, `db.operation`, `db.statement`, `db.duration`, `error`.

Для batch дополнительно логируются ошибки отдельных запросов (`pgx batch query failed`).

## Метрики

| Метрика                        | Тип       | Labels            |
|--------------------------------|-----------|-------------------|
| `pgx_queries_total`            | Counter   | operation, status |
| `pgx_query_duration_seconds`   | Histogram | operation, status |

Значения `operation`: `select`, `insert`, `update`, `delete`, `batch`, `connect`, `prepare`, `copy_from`.

## Метрики connection pool

`PoolStatsReporter` периодически снимает `*pgxpool.Stat` и публикует значения в
виде гейджей. Запускайте `Run` в отдельной горутине; репортер останавливается
при отмене `ctx`.

```go
import (
    "github.com/jackc/pgx/v5/pgxpool"
    "github.com/TraumTech/stapel-go/observability/pgx"
)

pool, _ := pgxpool.New(ctx, connString)

reporter := observabilitypgx.NewPoolStatsReporter(pool, obs)
go reporter.Run(ctx)
```

Период опроса по умолчанию — 10s, настраивается через `WithPoolStatsInterval`:

```go
reporter := observabilitypgx.NewPoolStatsReporter(pool, obs,
    observabilitypgx.WithPoolStatsInterval(30*time.Second),
)
```

| Метрика                               | Тип   | Описание                                            |
|---------------------------------------|-------|-----------------------------------------------------|
| `pgx_pool_acquire_count`              | Gauge | Суммарное число успешных acquire                    |
| `pgx_pool_acquire_duration_seconds`   | Gauge | Суммарное время успешных acquire, сек               |
| `pgx_pool_acquired_conns`             | Gauge | Текущее число занятых коннектов                     |
| `pgx_pool_canceled_acquire_count`     | Gauge | Число acquire, отменённых контекстом                |
| `pgx_pool_constructing_conns`         | Gauge | Текущее число создаваемых коннектов                 |
| `pgx_pool_empty_acquire_count`        | Gauge | Число acquire, ждавших коннект (пул был пуст)       |
| `pgx_pool_idle_conns`                 | Gauge | Текущее число свободных коннектов                   |
| `pgx_pool_max_conns`                  | Gauge | Максимальный размер пула                            |
| `pgx_pool_total_conns`                | Gauge | Текущее общее число коннектов в пуле                |
| `pgx_pool_new_conns_count`            | Gauge | Суммарное число открытых новых коннектов            |
| `pgx_pool_max_lifetime_destroy_count` | Gauge | Число коннектов, закрытых по `MaxConnLifetime`      |
| `pgx_pool_max_idle_destroy_count`     | Gauge | Число коннектов, закрытых по `MaxConnIdleTime`      |

## Извлечение операции из SQL

Первое слово SQL-запроса определяет тип операции: `SELECT * FROM users` -> `select`. Пустой SQL -> `query`.

Имя таблицы извлекается из `FROM`, `INTO`, `UPDATE`, `TABLE`, `JOIN` для формирования имени спана.
