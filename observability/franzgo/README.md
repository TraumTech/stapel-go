# observabilityfranzgo

Инструментирование Kafka-клиента [franz-go](https://github.com/twmb/franz-go) (`kgo`) логированием,
метриками и трассировкой поверх `observability.Observer`.

Инструментирование разбито на два слоя:

- **Слой записей** (`Producer` / `Consumer`) — спан, метрика и лог на каждую produce/consume запись
  плюс пропагация trace-контекста через заголовки записи. Основной слой для приложения.
- **Слой транспорта** (`Hooks`) — реализация `kgo.Hook`: метрики батчей, брокерных соединений,
  throttling'а и ошибок consumer-группы. Подключается через `kgo.WithHooks` и не меняет прикладной код.

## Producer

```go
producer := observabilityfranzgo.NewProducer(obs)

// Асинхронно (сигнатура совпадает с kgo.Client.Produce):
producer.Produce(ctx, cl, &kgo.Record{Topic: "orders", Value: data}, func(r *kgo.Record, err error) {
    if err != nil { /* ... */ }
})

// Синхронно, возвращает первую ошибку:
err := producer.ProduceSync(ctx, cl, rec1, rec2)
```

Producer открывает спан `SpanKindProducer`, инжектит trace-контекст в `record.Headers` и в promise
пишет метрику, лог и завершает спан (с partition/offset из результата).

## Consumer

Consumer **не управляет оффсетами** — commit целиком на стороне приложения
(`cl.CommitRecords` / `cl.MarkCommitRecords` / `cl.CommitUncommittedOffsets`). Доступны три стиля обхода.

**`Iterate`** — хелпер берёт цикл на себя, ошибка обработчика попадает в статус спана:

```go
for {
    fetches := cl.PollFetches(ctx)
    consumer.Iterate(ctx, fetches, func(ctx context.Context, r *kgo.Record) error {
        if err := handle(ctx, r); err != nil {
            return err // спан → error, оффсет не помечаем
        }
        cl.MarkCommitRecords(r)
        return nil
    })
}
```

**`Start`** — ручное управление циклом и commit'ом:

```go
it := fetches.RecordIter()
for !it.Done() {
    r := it.Next()
    ctx, finish := consumer.Start(ctx, r)
    err := handle(ctx, r)
    finish(err)
    if err == nil {
        _ = cl.CommitRecords(ctx, r)
    }
}
```

**`Records`** — range-over-func итератор; ошибку обработчика прокидывают через `MarkError`:

```go
for ctx, r := range consumer.Records(ctx, fetches) {
    if err := handle(ctx, r); err != nil {
        observabilityfranzgo.MarkError(ctx, err)
        continue
    }
    cl.MarkCommitRecords(r)
}
```

Каждая запись получает спан `SpanKindConsumer` с trace-контекстом, извлечённым из её заголовков.

**Recovery.** В callback-методах (`Iterate`, `IterateBatch`), где SDK сам вызывает функцию
приложения, паника обработчика перехватывается, оборачивается в `panicError` (со стек-трейсом)
и трактуется как ошибка обработки записи/батча: попадает в статус спана, метрику и лог, после
чего обход продолжается со следующей записи — «ядовитое» сообщение не роняет consumer-горутину.
Дополнительно инкрементируется отдельный счётчик `controller_panics_recovered_total{controller="kafka", method}`
(method = топик), отделяющий паники от штатных ошибок обработки.
В range-итераторах (`Records`, `Batches`) телом цикла управляет приложение, поэтому паника там
**не** перехватывается и распространяется по обычной семантике Go.

## Hooks (слой транспорта)

```go
hooks := observabilityfranzgo.NewHooks(obs)

cl, err := kgo.NewClient(
    kgo.SeedBrokers("localhost:9092"),
    kgo.WithHooks(hooks),
)
```

## LagReporter (отставание группы)

Отставание consumer-группы — это не событие клиента, а admin-запрос (`kadm.Lag`),
поэтому оно вынесено в отдельный фоновый репортёр. Конструктор сам регистрирует
репортёр в жизненном цикле Observer'а (`obs.Register`) — отдельно запускать `Run`
не нужно, он стартует вместе с `obs.Run`:

```go
observabilityfranzgo.NewLagReporter(obs, cl, "my-group",
    observabilityfranzgo.WithLagInterval(15*time.Second))

// репортёр уже зарегистрирован; общий жизненный цикл запускает его сам:
go obs.Run(ctx)
```

Репортёр публикует первый отчёт сразу и далее каждый `interval`, пока не отменят
`ctx`. Отставание пишется в gauge `kafka_consumer_lag` в разрезе `topic`/`partition` —
суммарный лаг группы получается агрегацией: `sum(kafka_consumer_lag{group="my-group"})`.
Партиции, исчезнувшие между опросами (ребаланс, отзыв партиции), обнуляются, чтобы
gauge не застревал на устаревшем значении.

## Метрики

| Метрика                                                                           | Тип       | Лейблы                        | Слой      |
|-----------------------------------------------------------------------------------|-----------|-------------------------------|-----------|
| `kafka_produce_records_total`                                                     | Counter   | `topic`, `status`             | записи    |
| `kafka_produce_duration_seconds`                                                  | Histogram | `topic`, `status`             | записи    |
| `kafka_consume_records_total`                                                     | Counter   | `topic`, `status`             | записи    |
| `kafka_consume_duration_seconds`                                                  | Histogram | `topic`, `status`             | записи    |
| `kafka_consume_batches_total`                                                     | Counter   | `topic`, `status`             | записи    |
| `kafka_consume_batch_duration_seconds`                                            | Histogram | `topic`, `status`             | записи    |
| `kafka_consumer_lag`                                                              | Gauge     | `group`, `topic`, `partition` | lag       |
| `kafka_produce_batch_records_total`                                               | Counter   | `topic`                       | транспорт |
| `kafka_produce_uncompressed_bytes_total` / `kafka_produce_compressed_bytes_total` | Counter   | `topic`                       | транспорт |
| `kafka_fetch_batch_records_total`                                                 | Counter   | `topic`                       | транспорт |
| `kafka_fetch_uncompressed_bytes_total` / `kafka_fetch_compressed_bytes_total`     | Counter   | `topic`                       | транспорт |
| `kafka_broker_connects_total`                                                     | Counter   | `node`, `status`              | транспорт |
| `kafka_broker_disconnects_total`                                                  | Counter   | `node`                        | транспорт |
| `kafka_broker_write_bytes_total` / `kafka_broker_read_bytes_total`                | Counter   | `node`                        | транспорт |
| `kafka_broker_write_duration_seconds` / `kafka_broker_read_duration_seconds`      | Histogram | `node`                        | транспорт |
| `kafka_broker_throttle_duration_seconds`                                          | Histogram | `node`                        | транспорт |
| `kafka_group_errors_total`                                                        | Counter   | —                             | транспорт |
| `controller_panics_recovered_total`                                               | Counter   | `controller`, `method`        | consumer  |

`kafka_consume_records_total` учитывает **все** обработанные записи независимо от стиля обхода: одиночные методы (`Iterate`/`Start`/`Records`) добавляют по одной записи, батчевые (`IterateBatch`/`StartBatch`/`Batches`) — по числу записей в батче (`+size`). Так общий throughput читается из одной метрики. Число самих батчей считает отдельный `kafka_consume_batches_total` (`+1` на батч), а `kafka_consume_batch_duration_seconds` измеряет длительность обработки батча целиком.

`controller_panics_recovered_total` — общий для всех SDK счётчик перехваченных recovery паник (`controller="kafka"`, `method` = топик). Инкрементируется в `Iterate`/`IterateBatch` при панике обработчика и отделяет паники от штатных ошибок в `kafka_consume_*` со `status="error"`.

## Конфигурация

| Опция / ENV                                                            | Описание                          | По умолчанию |
|------------------------------------------------------------------------|-----------------------------------|--------------|
| `WithSuccessLogLevel(level)` / `OBSERVABILITY_KAFKA_SUCCESS_LOG_LEVEL` | Уровень лога успешных операций    | `DEBUG`      |
| `WithLagInterval(d)` / `OBSERVABILITY_KAFKA_LAG_INTERVAL`              | Интервал опроса отставания группы | `30s`        |

> `HookBrokerE2E` намеренно не реализуется: он дублирует `OnBrokerWrite`/`OnBrokerRead` и привёл бы
> к двойному учёту байтов. Per-record хуки franz-go (`HookFetch/ProduceRecord*`) не используются —
> их роль выполняют `Producer`/`Consumer`.
