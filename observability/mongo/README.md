# observabilitymongo

MongoDB monitor для `go.mongodb.org/mongo-driver` (v1). Обеспечивает логирование, метрики и трассировку команд.

Для `mongo-driver/v2` используйте [observabilitymongov2](../observabilitymongov2/README.md).

## Использование

```go
import (
    "go.mongodb.org/mongo-driver/mongo/options"
    "github.com/TraumTech/stapel-go/observability/mongo"
)

monitor := observabilitymongo.NewMonitor(obs)

opts := options.Client().
    ApplyURI("mongodb://localhost:27017").
    SetMonitor(monitor)
```

### Настройка уровня логирования успешных команд

По умолчанию успешные команды логируются с уровнем `Debug`. Уровень можно изменить через переменную окружения или опцию:

```bash
export OBSERVABILITY_MONGO_SUCCESS_LOG_LEVEL=INFO
```

```go
monitor := observabilitymongo.NewMonitor(obs,
    observabilitymongo.WithSuccessLogLevel(observability.LevelInfo),
)
```

Приоритет: опция > `OBSERVABILITY_MONGO_SUCCESS_LOG_LEVEL` > `Debug`.

## Comment как имя операции

Если в команде MongoDB есть поле `comment` (строка), оно используется как имя спана вместо `commandName`:

```go
cursor, err := collection.Find(ctx, filter, options.Find().SetComment("getUserById"))
// span name = "getUserById" вместо "find"
```

## Особенности mongo-driver v1

В v1 `DatabaseName` доступен только в `CommandStartedEvent`. SDK сохраняет его через `sync.Map` по `RequestID` для использования в `Succeeded`/`Failed` обработчиках.

## Трассировка

Создаёт span (`SpanKindClient`) на каждую команду.

Атрибуты: `db.system` (`mongodb`), `db.name`, `db.operation`, `db.mongodb.collection`.

## Логирование

| Событие   | Уровень                                   | Сообщение                   |
|-----------|-------------------------------------------|-----------------------------|
| Started   | Debug (настраивается)                     | `mongodb command started`   |
| Succeeded | Debug (настраивается)                     | `mongodb command succeeded` |
| Failed    | Error                                     | `mongodb command failed`    |

Уровень успешных событий настраивается через `OBSERVABILITY_MONGO_SUCCESS_LOG_LEVEL` или `WithSuccessLogLevel`.

## Метрики

| Метрика                            | Тип       | Labels                     |
|------------------------------------|-----------|----------------------------|
| `mongodb_commands_total`           | Counter   | command, database, status  |
| `mongodb_command_duration_seconds` | Histogram | command, database, status  |
