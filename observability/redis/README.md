# observabilityredis

SDK-пакет для observability Redis-операций через `redis.Hook` из `github.com/redis/go-redis/v9`.

Обеспечивает логирование, метрики и трассировку Redis команд.

## Использование

```go
import (
    "github.com/redis/go-redis/v9"
    "github.com/TraumTech/stapel-go/observability/redis"
)

hook := observabilityredis.NewHook(obs)

client := redis.NewClient(&redis.Options{Addr: ":6379"})
client.AddHook(hook)
```

### Настройка уровня логирования успешных команд

По умолчанию успешные команды логируются с уровнем `Debug`. Уровень можно изменить через переменную окружения или опцию:

```bash
export OBSERVABILITY_REDIS_SUCCESS_LOG_LEVEL=INFO
```

```go
hook := observabilityredis.NewHook(obs,
    observabilityredis.WithSuccessLogLevel(observability.LevelInfo),
)
```

Приоритет: опция > `OBSERVABILITY_REDIS_SUCCESS_LOG_LEVEL` > `Debug`.

## Компоненты

### Трассировка

Создаёт span на каждую Redis команду (`SpanKindClient`).

Атрибуты спана:
- `db.system` — `redis`
- `db.operation` — имя команды

`redis.Nil` (key not found) не считается ошибкой — span завершается со статусом OK.

### Логирование

| Результат | Уровень               | Сообщение                 |
|-----------|-----------------------|---------------------------|
| Успех     | Debug (настраивается) | `redis command completed` |
| Ошибка    | Error                 | `redis command failed`    |

Уровень успешных команд настраивается через `OBSERVABILITY_REDIS_SUCCESS_LOG_LEVEL` или `WithSuccessLogLevel`.

Поля: `db.system`, `db.operation`, `db.duration`, `error` (только при ошибке).

`redis.Nil` логируется как успешная операция.

### Метрики

| Метрика                          | Тип       | Labels           |
|----------------------------------|-----------|------------------|
| `redis_commands_total`           | Counter   | command, status  |
| `redis_command_duration_seconds` | Histogram | command, status  |
| `redis_dials_total`              | Counter   | network, status  |
| `redis_dial_duration_seconds`    | Histogram | network, status  |

Значения `status`: `ok`, `error`. `redis.Nil` = `ok` (только для команд).

`redis_dial_duration_seconds` меряет установку соединения отдельно. Без неё
время dial go-redis сворачивается в длительность той команды, что открыла
коннект (`ProcessHook` оборачивает `pool.Get()` + dial + RTT), из-за чего хвост
установки соединения (напр. TCP SYN RTO ~1s) выглядит как медленный `get`/`set`.

## Метрики пула соединений

`NewPoolStatsReporter` периодически снимает `*redis.PoolStats` и публикует его
полями. Покрывает то, что хук на каждой команде поймать не может:
насыщение пула, тайм-ауты ожидания коннекта, нарастание stale-коннектов.

```go
client := redis.NewClient(&redis.Options{Addr: ":6379"})
client.AddHook(observabilityredis.NewHook(obs))

go observabilityredis.NewPoolStatsReporter(client, obs).Run(ctx)
```

`Run` блокируется до отмены `ctx`; при старте делает immediate-report, далее по
тикеру (по умолчанию 10s, настраивается через `WithPoolStatsInterval`).

Аргумент `client` — любой тип, удовлетворяющий интерфейсу `PoolStatter`
(`PoolStats() *redis.PoolStats`): `*redis.Client`, `*redis.ClusterClient`,
`*redis.Ring` и т.д.

| Метрика                            | Семантика                                                    |
|------------------------------------|--------------------------------------------------------------|
| `redis_pool_hits`                  | повторно использованных коннектов из пула (cumulative)       |
| `redis_pool_misses`                | коннектов, созданных в момент запроса (cumulative)           |
| `redis_pool_timeouts`              | тайм-аутов ожидания свободного коннекта (cumulative)         |
| `redis_pool_wait_count`            | случаев ожидания свободного коннекта (cumulative)            |
| `redis_pool_wait_duration_seconds` | суммарное время ожидания, сек (cumulative)                   |
| `redis_pool_unusable`              | коннектов, помеченных как непригодные (cumulative)           |
| `redis_pool_stale_conns`           | удалённых stale-коннектов (cumulative)                       |
| `redis_pool_total_conns`           | текущее общее число коннектов в пуле                         |
| `redis_pool_idle_conns`            | текущее число свободных коннектов                            |
| `redis_pool_pending_requests`      | текущее число запросов, ожидающих коннект                    |

Все метрики — Gauge (`Set`-ом проставляется текущее значение из `PoolStats`).
Для cumulative-метрик в дашбордах применяйте `rate()`/`increase()`; для
state-метрик (`total_conns`/`idle_conns`/`pending_requests`) — читайте напрямую.
