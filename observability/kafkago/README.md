# observabilitykafkago

Инструментирование Kafka-клиента [kafka-go](https://github.com/segmentio/kafka-go) логированием,
метриками и трассировкой поверх `observability.Observer`.

Инструментирование разбито на два слоя:

- **Слой записей** (`Producer` / `Consumer`) — спан, метрика и лог на каждое produce/consume сообщение
  плюс пропагация trace-контекста через заголовки сообщения. Основной слой для приложения.
- **Слой транспорта** (`StatsReporter`) — фоновый репортёр, периодически снимающий `Writer.Stats()` /
  `Reader.Stats()` и публикующий транспортные метрики (объёмы, ошибки, длительности) и отставание группы.
  Регистрируется в жизненном цикле Observer'а и не меняет прикладной код.

В отличие от franz-go, у kafka-go нет per-event хуков транспорта — вся транспортная телеметрия снимается
через `Stats()`. Счётчики `Stats()` сбрасываются при чтении (reset-on-read), поэтому `StatsReporter`
становится **единственным владельцем** вызова `Stats()` для своего `Writer`/`Reader`: приложению не следует
вызывать `Stats()` самостоятельно, иначе дельты будут «украдены» и потеряны.

## Producer

```go
producer := observabilitykafkago.NewProducer(obs, "orders") // "orders" — Writer.Topic по умолчанию

err := producer.WriteMessages(ctx, writer,
    kafka.Message{Value: data1},
    kafka.Message{Value: data2},
)
```

`WriteMessages` оборачивает `kafka.Writer.WriteMessages`: на каждое сообщение открывает спан
`SpanKindProducer`, инжектит trace-контекст в его заголовки, затем одним вызовом отправляет все
сообщения и в конце пишет метрику, лог и завершает спан с ошибкой этого сообщения. Длительность общая
для всех сообщений вызова — это время одного `WriteMessages`.

При синхронной отправке `kafka.WriteErrors` содержит ошибку по каждому сообщению (по индексу), и каждый
спан получает свою. Если writer работает в режиме `Async`, `WriteMessages` сразу возвращает `nil`,
поэтому все спаны завершаются как успешные. Топик берётся из `msg.Topic`, иначе — из топика, переданного
в `NewProducer` (соответствует `kafka.Writer.Topic`).

## Consumer

Consumer **не управляет оффсетами** — commit целиком на стороне приложения (`Reader.CommitMessages`).
У kafka-go `Reader` потоковый, без батчей по топик-партициям, как у franz-go. Доступны три стиля обхода.

**`Consume`** — хелпер берёт цикл на себя (читает `FetchMessage` до ошибки/отмены ctx), ошибка
обработчика попадает в статус спана; паника обработчика перехватывается:

```go
err := consumer.Consume(ctx, reader, func(ctx context.Context, msg *kafka.Message) error {
    if err := handle(ctx, msg); err != nil {
        return err // спан → error
    }
    return reader.CommitMessages(ctx, *msg)
})
// err — терминальная ошибка чтения (отмена ctx, закрытие reader'а)
```

**`Start`** — ручное управление циклом и commit'ом:

```go
for {
    msg, err := reader.FetchMessage(ctx)
    if err != nil {
        break
    }
    ctx, finish := consumer.Start(ctx, &msg)
    err = handle(ctx, &msg)
    finish(err)
    if err == nil {
        _ = reader.CommitMessages(ctx, msg)
    }
}
```

**`Messages`** — range-over-func итератор; ошибку обработчика прокидывают через `MarkError`:

```go
for ctx, msg := range consumer.Messages(ctx, reader) {
    if err := handle(ctx, msg); err != nil {
        observabilitykafkago.MarkError(ctx, err)
        continue
    }
    _ = reader.CommitMessages(ctx, *msg)
}
```

Каждое сообщение получает спан `SpanKindConsumer` с trace-контекстом, извлечённым из его заголовков.

### Батчи

`Reader` отдаёт сообщения по одному; накопление в батч — на стороне приложения. Накопленный срез
инструментируется как один батч (один спан/метрика/лог):

```go
// ConsumeBatch — с перехватом паники:
err := consumer.ConsumeBatch(ctx, msgs, func(ctx context.Context, msgs []kafka.Message) error {
    return handleBatch(ctx, msgs)
})

// StartBatch — ручное управление:
ctx, finish := consumer.StartBatch(ctx, msgs)
err := handleBatch(ctx, msgs)
finish(err)
```

`topic`/`partition` берутся из первого сообщения среза.

**Recovery.** В callback-методах (`Consume`, `ConsumeBatch`), где SDK сам вызывает функцию приложения,
паника обработчика перехватывается, оборачивается в `panicError` (со стек-трейсом) и трактуется как
ошибка обработки сообщения/батча: попадает в статус спана, метрику и лог, после чего обход продолжается
со следующего сообщения. Дополнительно инкрементируется счётчик
`controller_panics_recovered_total{controller="kafka", method}` (method = топик). В range-итераторе
`Messages` телом цикла управляет приложение, поэтому паника там **не** перехватывается.

## StatsReporter (слой транспорта)

```go
// Producer-сторона:
observabilitykafkago.NewWriterStatsReporter(obs, writer)
// Consumer-сторона (публикует и kafka_consumer_lag):
observabilitykafkago.NewReaderStatsReporter(obs, reader)

// репортёры уже зарегистрированы в obs.Register; общий жизненный цикл запускает их сам:
go obs.Run(ctx)
```

Репортёр снимает `Stats()` каждые `interval` (по умолчанию 15s, см. `WithStatsInterval`), публикует
счётчики (дельты за интервал) и gauge'и (мгновенные значения), а по отмене ctx делает финальный снимок,
чтобы не потерять дельты последнего неполного интервала.

Отставание группы пишется в gauge `kafka_consumer_lag` в разрезе `group`/`topic`/`partition`. Источник —
`Reader.Stats().Lag`; для group-ридера это лаг последней прочитанной топик-партиции (ограничение
`Reader.Stats`).

## Метрики

| Метрика                                                                             | Тип       | Лейблы                        | Слой      |
|-------------------------------------------------------------------------------------|-----------|-------------------------------|-----------|
| `kafka_produce_records_total`                                                       | Counter   | `topic`, `status`             | записи    |
| `kafka_produce_duration_seconds`                                                    | Histogram | `topic`, `status`             | записи    |
| `kafka_consume_records_total`                                                       | Counter   | `topic`, `status`             | записи    |
| `kafka_consume_duration_seconds`                                                    | Histogram | `topic`, `status`             | записи    |
| `kafka_consume_batches_total`                                                       | Counter   | `topic`, `status`             | записи    |
| `kafka_consume_batch_duration_seconds`                                              | Histogram | `topic`, `status`             | записи    |
| `kafka_consumer_lag`                                                                | Gauge     | `group`, `topic`, `partition` | транспорт |
| `kafka_writer_writes_total` / `kafka_writer_messages_total`                         | Counter   | `topic`                       | транспорт |
| `kafka_writer_message_bytes_total` / `kafka_writer_errors_total`                    | Counter   | `topic`                       | транспорт |
| `kafka_writer_retries_total`                                                        | Counter   | `topic`                       | транспорт |
| `kafka_writer_batch_seconds_avg` / `kafka_writer_write_seconds_avg`                 | Gauge     | `topic`                       | транспорт |
| `kafka_writer_wait_seconds_avg`                                                     | Gauge     | `topic`                       | транспорт |
| `kafka_writer_batch_size_avg` / `kafka_writer_batch_bytes_avg`                      | Gauge     | `topic`                       | транспорт |
| `kafka_reader_fetches_total` / `kafka_reader_messages_total`                        | Counter   | `topic`                       | транспорт |
| `kafka_reader_message_bytes_total` / `kafka_reader_errors_total`                    | Counter   | `topic`                       | транспорт |
| `kafka_reader_timeouts_total` / `kafka_reader_rebalances_total`                     | Counter   | `topic`                       | транспорт |
| `kafka_reader_dials_total`                                                          | Counter   | `topic`                       | транспорт |
| `kafka_reader_offset` / `kafka_reader_queue_length` / `kafka_reader_queue_capacity` | Gauge     | `topic`                       | транспорт |
| `kafka_reader_fetch_size_avg` / `kafka_reader_fetch_bytes_avg`                      | Gauge     | `topic`                       | транспорт |
| `kafka_reader_wait_seconds_avg` / `kafka_reader_read_seconds_avg`                   | Gauge     | `topic`                       | транспорт |
| `controller_panics_recovered_total`                                                 | Counter   | `controller`, `method`        | consumer  |

`kafka_consume_records_total` учитывает **все** обработанные сообщения независимо от стиля обхода:
одиночные методы (`Consume`/`Start`/`Messages`) добавляют по одному, батчевые (`ConsumeBatch`/`StartBatch`)
— по числу сообщений в батче (`+size`). Так общий throughput читается из одной метрики. Число самих
батчей считает отдельный `kafka_consume_batches_total` (`+1` на батч), а `kafka_consume_batch_duration_seconds`
измеряет длительность обработки батча целиком.

`controller_panics_recovered_total` — общий для всех SDK счётчик перехваченных recovery паник
(`controller="kafka"`, `method` = топик). Инкрементируется в `Consume`/`ConsumeBatch` при панике
обработчика и отделяет паники от штатных ошибок в `kafka_consume_*` со `status="error"`.

## Конфигурация

| Опция / ENV                                                            | Описание                          | По умолчанию |
|------------------------------------------------------------------------|-----------------------------------|--------------|
| `WithSuccessLogLevel(level)` / `OBSERVABILITY_KAFKA_SUCCESS_LOG_LEVEL` | Уровень лога успешных операций    | `DEBUG`      |
| `WithStatsInterval(d)` / `OBSERVABILITY_KAFKA_STATS_INTERVAL`          | Интервал опроса `Stats()`         | `15s`        |
