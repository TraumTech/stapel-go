// Package observabilityriver инструментирует очередь задач River
// ([github.com/riverqueue/river]) логированием, метриками и трассировкой поверх
// observability.Observer.
//
// Инструментирование реализовано через middleware River
// (rivertype.Middleware) и подключается одним полем конфигурации клиента:
//
//	cfg := &river.Config{
//		Middleware: observabilityriver.NewMiddleware(obs),
//	}
//
// NewMiddleware возвращает два middleware:
//
//   - Insert (rivertype.JobInsertMiddleware) — спан (SpanKindProducer), метрика
//     и лог на каждую вставку задач, плюс инжект trace-контекста в метаданные
//     задачи (observability.Propagator). Срабатывает на client.Insert/InsertMany
//     и их Tx-вариантах.
//
//   - Worker (rivertype.WorkerMiddleware) — спан (SpanKindConsumer), метрика и
//     лог на каждую обработку задачи, извлечение trace-контекста из метаданных
//     задачи и перехват паник обработчика. Оборачивает выполнение воркера.
//
// Trace-контекст переносится между вставкой и обработкой через JSON-метаданные
// задачи (поле Metadata): insert-middleware кладёт его в метаданные, а
// worker-middleware извлекает — связывая спан обработки со спаном вставки даже
// в разных процессах.
//
// Имя пакета совпадает с именем директории — потребителям не нужны
// import-алиасы.
package observabilityriver
