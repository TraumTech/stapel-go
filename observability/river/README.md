# observabilityriver

Инструментирование очереди задач [River](https://github.com/riverqueue/river) логированием,
метриками и трассировкой поверх `observability.Observer`.

Инструментирование реализовано через middleware River (`rivertype.Middleware`) и подключается
одним полем конфигурации клиента. `NewMiddleware` возвращает два middleware:

- **Insert** (`rivertype.JobInsertMiddleware`) — спан (`SpanKindProducer`), метрика и лог на каждую
  вставку задач плюс инжект trace-контекста в метаданные задачи. Срабатывает на
  `client.Insert`/`InsertMany` и их `Tx`-вариантах.
- **Worker** (`rivertype.WorkerMiddleware`) — спан (`SpanKindConsumer`), метрика и лог на каждую
  обработку задачи, извлечение trace-контекста из метаданных и перехват паник обработчика.

> Совместимость: модуль закреплён на `rivertype v0.30.2` — последней версии, совместимой с `go 1.24`
> (начиная с `v0.34.0` River требует `go 1.25`). Интерфейсы middleware с тех пор не менялись.

## Подключение

```go
import (
    "github.com/riverqueue/river"
    "github.com/TraumTech/stapel-go/observability/river"
)

cfg := &river.Config{
    Queues: map[string]river.QueueConfig{river.QueueDefault: {MaxWorkers: 10}},
    Workers: workers,
    Middleware: observabilityriver.NewMiddleware(obs),
}

client, err := river.NewClient(driver, cfg)
```

Прикладной код воркеров и вставки задач менять не нужно — middleware оборачивает обе операции.

## Пропагация трассировки

Insert-middleware кладёт trace-контекст в JSON-метаданные задачи (поле `Metadata`, ключ
`__observability_trace`), а worker-middleware извлекает его перед обработкой. Это связывает спан
обработки со спаном вставки даже когда вставка и обработка происходят в разных процессах.
Прикладные метаданные сохраняются — добавляется только зарезервированный ключ. Если глобальный
`observability.Propagator` не настроен (no-op по умолчанию), метаданные не меняются.

## Recovery

Паника обработчика задачи перехватывается worker-middleware, оборачивается в `panicError`
(со стек-трейсом) и трактуется как ошибка обработки: попадает в статус спана, метрику и лог, после
чего возвращается River как обычная ошибка — задача уходит в retry по штатной политике клиента.
Дополнительно инкрементируется счётчик `controller_panics_recovered_total{controller="river", method}`
(`method` = kind задачи), отделяющий паники от штатных ошибок.

## Метрики

| Метрика                         | Тип       | Лейблы                   | Операция |
|---------------------------------|-----------|--------------------------|----------|
| `river_insert_jobs_total`       | Counter   | `kind`, `queue`, `status`| insert   |
| `river_insert_duration_seconds` | Histogram | `status`                 | insert   |
| `river_work_jobs_total`         | Counter   | `kind`, `queue`, `status`| work     |
| `river_work_duration_seconds`   | Histogram | `kind`, `queue`, `status`| work     |
| `controller_panics_recovered_total` | Counter | `controller`, `method`  | work     |

`river_insert_duration_seconds` измеряет длительность всей операции вставки батча (одно наблюдение
на вызов `InsertMany`), поэтому лейблов `kind`/`queue` у неё нет — в одном батче задачи могут быть
разных типов. Количество задач в батче учитывается счётчиком `river_insert_jobs_total`.

`controller_panics_recovered_total` — общий для всех SDK счётчик перехваченных recovery паник
(`controller="river"`, `method` = kind задачи).

## Конфигурация

| Опция / ENV                                                             | Описание                       | По умолчанию |
|------------------------------------------------------------------------|--------------------------------|--------------|
| `WithSuccessLogLevel(level)` / `OBSERVABILITY_RIVER_SUCCESS_LOG_LEVEL`  | Уровень лога успешных операций  | `DEBUG`      |
