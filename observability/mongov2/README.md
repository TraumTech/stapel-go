# observabilitymongov2

MongoDB monitor для `go.mongodb.org/mongo-driver/v2`. Обеспечивает логирование, метрики и трассировку команд.

Для `mongo-driver` v1 используйте [observabilitymongo](../observabilitymongo/README.md).

## Использование

```go
import (
    "go.mongodb.org/mongo-driver/v2/mongo/options"
    "github.com/TraumTech/stapel-go/observability/mongov2"
)

monitor := observabilitymongov2.NewMonitor(obs)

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
monitor := observabilitymongov2.NewMonitor(obs,
    observabilitymongov2.WithSuccessLogLevel(observability.LevelInfo),
)
```

Приоритет: опция > `OBSERVABILITY_MONGO_SUCCESS_LOG_LEVEL` > `Debug`.

## Comment как имя операции

Если в команде MongoDB есть поле `comment` (строка), оно используется как имя спана вместо `commandName`:

```go
cursor, err := collection.Find(ctx, filter, options.Find().SetComment("getUserById"))
// span name = "getUserById" вместо "find"
```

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
