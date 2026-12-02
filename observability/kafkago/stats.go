package observabilitykafkago

import (
	"context"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/TraumTech/stapel-go/observability"
)

// writerStatsSource — источник статистики writer'а. В проде реализуется
// *kafka.Writer; выделен в интерфейс ради тестируемости.
type writerStatsSource interface {
	Stats() kafka.WriterStats
}

// readerStatsSource — источник статистики reader'а. В проде реализуется
// *kafka.Reader; выделен в интерфейс ради тестируемости.
type readerStatsSource interface {
	Stats() kafka.ReaderStats
}

// StatsReporter периодически опрашивает Stats() своего Writer или Reader и
// публикует транспортные метрики. Регистрируется в жизненном цикле Observer'а
// (obs.Register) — Run стартует вместе с obs.Run, отдельно запускать его не нужно.
//
// Счётчики kafka-go в Stats() сбрасываются при чтении (reset-on-read), поэтому
// каждый снимок — это дельта за интервал, и репортёр становится единственным
// владельцем вызова Stats() для своего Writer/Reader. Приложению не следует
// вызывать Stats() самостоятельно, иначе часть дельт будет потеряна.
type StatsReporter struct {
	interval time.Duration
	report   func(ctx context.Context)
}

// Run публикует снимок Stats() каждые interval, пока не отменят ctx. По отмене
// делает финальный снимок, чтобы не потерять дельты последнего неполного
// интервала, и возвращает nil.
func (r *StatsReporter) Run(ctx context.Context) error {
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			r.report(context.WithoutCancel(ctx))
			return nil
		case <-ticker.C:
			r.report(ctx)
		}
	}
}

// NewWriterStatsReporter создаёт репортёр транспортных метрик kafka.Writer и
// регистрирует его в жизненном цикле Observer'а (obs.Register).
func NewWriterStatsReporter(obs observability.Observer, w *kafka.Writer, opts ...Option) *StatsReporter {
	return newWriterStatsReporter(obs, w, opts...)
}

func newWriterStatsReporter(obs observability.Observer, src writerStatsSource, opts ...Option) *StatsReporter {
	o := resolveOptions(opts)
	m := newWriterStatsMetrics(obs)
	r := &StatsReporter{
		interval: o.statsInterval,
		report: func(ctx context.Context) {
			m.report(ctx, src.Stats())
		},
	}
	obs.Register(r.Run)
	return r
}

// NewReaderStatsReporter создаёт репортёр транспортных метрик kafka.Reader и
// регистрирует его в жизненном цикле Observer'а (obs.Register). Помимо объёмов и
// ошибок публикует отставание в gauge kafka_consumer_lag. Для group-ридера лаг
// отражает последнюю прочитанную топик-партицию (ограничение Reader.Stats).
func NewReaderStatsReporter(obs observability.Observer, r *kafka.Reader, opts ...Option) *StatsReporter {
	return newReaderStatsReporter(obs, r, r.Config().GroupID, opts...)
}

func newReaderStatsReporter(obs observability.Observer, src readerStatsSource, group string, opts ...Option) *StatsReporter {
	o := resolveOptions(opts)
	m := newReaderStatsMetrics(obs)
	r := &StatsReporter{
		interval: o.statsInterval,
		report: func(ctx context.Context) {
			m.report(ctx, src.Stats(), group)
		},
	}
	obs.Register(r.Run)
	return r
}

func topicAttr(topic string) observability.KeyValue {
	return observability.KeyValue{Key: "topic", Value: topic}
}

// --- Writer ---

type writerStatsMetrics struct {
	writes   observability.Counter
	messages observability.Counter
	bytes    observability.Counter
	errors   observability.Counter
	retries  observability.Counter

	batchSeconds observability.Gauge
	writeSeconds observability.Gauge
	waitSeconds  observability.Gauge
	batchSize    observability.Gauge
	batchBytes   observability.Gauge
}

func newWriterStatsMetrics(m observability.Metrics) *writerStatsMetrics {
	topic := observability.WithLabels("topic")
	return &writerStatsMetrics{
		writes: m.Counter("kafka_writer_writes_total",
			observability.WithHelp("Количество запросов записи (батчей), отправленных writer'ом"), topic),
		messages: m.Counter("kafka_writer_messages_total",
			observability.WithHelp("Количество сообщений, записанных writer'ом"), topic),
		bytes: m.Counter("kafka_writer_message_bytes_total",
			observability.WithHelp("Байты сообщений, записанных writer'ом"), topic),
		errors: m.Counter("kafka_writer_errors_total",
			observability.WithHelp("Количество ошибок записи writer'а"), topic),
		retries: m.Counter("kafka_writer_retries_total",
			observability.WithHelp("Количество повторов записи writer'а"), topic),
		batchSeconds: m.Gauge("kafka_writer_batch_seconds_avg",
			observability.WithHelp("Средняя длительность формирования батча writer'а за интервал, секунды"), topic),
		writeSeconds: m.Gauge("kafka_writer_write_seconds_avg",
			observability.WithHelp("Средняя длительность записи батча writer'а за интервал, секунды"), topic),
		waitSeconds: m.Gauge("kafka_writer_wait_seconds_avg",
			observability.WithHelp("Среднее время ожидания writer'а за интервал, секунды"), topic),
		batchSize: m.Gauge("kafka_writer_batch_size_avg",
			observability.WithHelp("Средний размер батча writer'а (сообщений) за интервал"), topic),
		batchBytes: m.Gauge("kafka_writer_batch_bytes_avg",
			observability.WithHelp("Средний размер батча writer'а (байты) за интервал"), topic),
	}
}

func (m *writerStatsMetrics) report(ctx context.Context, s kafka.WriterStats) {
	t := topicAttr(s.Topic)
	m.writes.Add(ctx, float64(s.Writes), t)
	m.messages.Add(ctx, float64(s.Messages), t)
	m.bytes.Add(ctx, float64(s.Bytes), t)
	m.errors.Add(ctx, float64(s.Errors), t)
	m.retries.Add(ctx, float64(s.Retries), t)
	m.batchSeconds.Set(ctx, s.BatchTime.Avg.Seconds(), t)
	m.writeSeconds.Set(ctx, s.WriteTime.Avg.Seconds(), t)
	m.waitSeconds.Set(ctx, s.WaitTime.Avg.Seconds(), t)
	m.batchSize.Set(ctx, float64(s.BatchSize.Avg), t)
	m.batchBytes.Set(ctx, float64(s.BatchBytes.Avg), t)
}

// --- Reader ---

type readerStatsMetrics struct {
	fetches    observability.Counter
	messages   observability.Counter
	bytes      observability.Counter
	errors     observability.Counter
	timeouts   observability.Counter
	rebalances observability.Counter
	dials      observability.Counter

	offset        observability.Gauge
	queueLength   observability.Gauge
	queueCapacity observability.Gauge
	fetchSize     observability.Gauge
	fetchBytes    observability.Gauge
	waitSeconds   observability.Gauge
	readSeconds   observability.Gauge

	lag observability.Gauge
}

func newReaderStatsMetrics(m observability.Metrics) *readerStatsMetrics {
	topic := observability.WithLabels("topic")
	return &readerStatsMetrics{
		fetches: m.Counter("kafka_reader_fetches_total",
			observability.WithHelp("Количество запросов чтения (fetch), выполненных reader'ом"), topic),
		messages: m.Counter("kafka_reader_messages_total",
			observability.WithHelp("Количество сообщений, прочитанных reader'ом"), topic),
		bytes: m.Counter("kafka_reader_message_bytes_total",
			observability.WithHelp("Байты сообщений, прочитанных reader'ом"), topic),
		errors: m.Counter("kafka_reader_errors_total",
			observability.WithHelp("Количество ошибок чтения reader'а"), topic),
		timeouts: m.Counter("kafka_reader_timeouts_total",
			observability.WithHelp("Количество таймаутов чтения reader'а"), topic),
		rebalances: m.Counter("kafka_reader_rebalances_total",
			observability.WithHelp("Количество ребалансов группы reader'а"), topic),
		dials: m.Counter("kafka_reader_dials_total",
			observability.WithHelp("Количество подключений reader'а к брокерам"), topic),
		offset: m.Gauge("kafka_reader_offset",
			observability.WithHelp("Текущий оффсет reader'а"), topic),
		queueLength: m.Gauge("kafka_reader_queue_length",
			observability.WithHelp("Длина внутренней очереди reader'а"), topic),
		queueCapacity: m.Gauge("kafka_reader_queue_capacity",
			observability.WithHelp("Ёмкость внутренней очереди reader'а"), topic),
		fetchSize: m.Gauge("kafka_reader_fetch_size_avg",
			observability.WithHelp("Среднее число сообщений в fetch reader'а за интервал"), topic),
		fetchBytes: m.Gauge("kafka_reader_fetch_bytes_avg",
			observability.WithHelp("Средний размер fetch reader'а (байты) за интервал"), topic),
		waitSeconds: m.Gauge("kafka_reader_wait_seconds_avg",
			observability.WithHelp("Среднее время ожидания reader'а за интервал, секунды"), topic),
		readSeconds: m.Gauge("kafka_reader_read_seconds_avg",
			observability.WithHelp("Среднее время чтения reader'а за интервал, секунды"), topic),
		lag: m.Gauge("kafka_consumer_lag",
			observability.WithHelp("Отставание consumer-группы (число несчитанных записей) по топик-партициям"),
			observability.WithLabels("group", "topic", "partition")),
	}
}

func (m *readerStatsMetrics) report(ctx context.Context, s kafka.ReaderStats, group string) {
	t := topicAttr(s.Topic)
	m.fetches.Add(ctx, float64(s.Fetches), t)
	m.messages.Add(ctx, float64(s.Messages), t)
	m.bytes.Add(ctx, float64(s.Bytes), t)
	m.errors.Add(ctx, float64(s.Errors), t)
	m.timeouts.Add(ctx, float64(s.Timeouts), t)
	m.rebalances.Add(ctx, float64(s.Rebalances), t)
	m.dials.Add(ctx, float64(s.Dials), t)
	m.offset.Set(ctx, float64(s.Offset), t)
	m.queueLength.Set(ctx, float64(s.QueueLength), t)
	m.queueCapacity.Set(ctx, float64(s.QueueCapacity), t)
	m.fetchSize.Set(ctx, float64(s.FetchSize.Avg), t)
	m.fetchBytes.Set(ctx, float64(s.FetchBytes.Avg), t)
	m.waitSeconds.Set(ctx, s.WaitTime.Avg.Seconds(), t)
	m.readSeconds.Set(ctx, s.ReadTime.Avg.Seconds(), t)
	m.lag.Set(ctx, float64(s.Lag),
		observability.KeyValue{Key: "group", Value: group},
		observability.KeyValue{Key: "topic", Value: s.Topic},
		observability.KeyValue{Key: "partition", Value: s.Partition},
	)
}
