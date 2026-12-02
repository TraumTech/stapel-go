// Package observabilitykafkago инструментирует Kafka-клиент kafka-go
// ([github.com/segmentio/kafka-go]) логированием, метриками и трассировкой
// поверх observability.Observer.
//
// Инструментирование разбито на два слоя:
//
//   - Слой записей (Producer / Consumer) — спан, метрика и лог на каждое
//     сообщение, плюс пропагация trace-контекста через заголовки сообщения
//     (observability.Propagator). Это основной слой для приложения.
//     Producer оборачивает kafka.Writer.WriteMessages. Consumer инструментирует
//     обработку сообщений, прочитанных из kafka.Reader (Start / Consume /
//     Messages), а для пакетной обработки — батч-методы (StartBatch /
//     ConsumeBatch): один спан, метрика и лог на батч сообщений.
//
//   - Слой транспорта (StatsReporter) — фоновый репортёр, периодически
//     опрашивающий kafka.Writer.Stats / kafka.Reader.Stats и публикующий
//     транспортные метрики (объёмы, ошибки, длительности), а для ридера —
//     отставание группы в gauge kafka_consumer_lag. Регистрируется в жизненном
//     цикле Observer'а (obs.Register) и стартует вместе с obs.Run.
//
// В отличие от franz-go, у kafka-go нет per-event хуков транспорта: вся
// транспортная телеметрия снимается через Stats(). Счётчики Stats() сбрасываются
// при чтении (reset-on-read), поэтому StatsReporter становится единственным
// владельцем вызова Stats() для своего Writer/Reader — приложению не следует
// вызывать Stats() самостоятельно, иначе дельты будут «украдены» и потеряны.
//
// Имя пакета совпадает с именем директории — потребителям не нужны
// import-алиасы.
package observabilitykafkago
