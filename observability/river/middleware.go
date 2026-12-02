package observabilityriver

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"time"

	"github.com/riverqueue/river/rivertype"

	"github.com/TraumTech/stapel-go/observability"
)

// NewMiddleware создаёт набор middleware River, инструментирующих вставку и
// обработку задач. Передаётся в river.Config.Middleware:
//
//	cfg := &river.Config{
//		Middleware: observabilityriver.NewMiddleware(obs),
//	}
//
// Возвращается два middleware: insert (rivertype.JobInsertMiddleware) и worker
// (rivertype.WorkerMiddleware).
func NewMiddleware(obs observability.Observer, opts ...Option) []rivertype.Middleware {
	o := resolveOptions(opts)
	tracer := newTracingCollector(obs)
	logging := newLoggingCollector(obs, o.successLevel)
	return []rivertype.Middleware{
		&insertMiddleware{
			tracer:  tracer,
			metrics: newInsertMetrics(obs),
			logging: logging,
		},
		&workerMiddleware{
			tracer:  tracer,
			metrics: newWorkMetrics(obs),
			logging: logging,
		},
	}
}

// insertMiddleware инструментирует вставку задач: спан (SpanKindProducer),
// метрики и лог на каждую операцию вставки, плюс инжект trace-контекста в
// метаданные каждой задачи.
type insertMiddleware struct {
	tracer  *tracingCollector
	metrics *insertMetrics
	logging *loggingCollector
}

func (*insertMiddleware) IsMiddleware() bool { return true }

func (m *insertMiddleware) InsertMany(
	ctx context.Context,
	manyParams []*rivertype.JobInsertParams,
	doInner func(context.Context) ([]*rivertype.JobInsertResult, error),
) ([]*rivertype.JobInsertResult, error) {
	counts := make(map[kindQueue]int, len(manyParams))
	commonKind := ""
	for i, p := range manyParams {
		p.Metadata = injectTrace(ctx, p.Metadata)
		counts[kindQueue{kind: p.Kind, queue: p.Queue}]++
		switch {
		case i == 0:
			commonKind = p.Kind
		case p.Kind != commonKind:
			commonKind = "" // батч разнотипный
		}
	}

	ctx, span := m.tracer.startInsert(ctx, commonKind, len(manyParams))
	start := time.Now()

	res, err := doInner(ctx)

	dur := time.Since(start)
	m.tracer.end(span, err)
	m.metrics.record(ctx, counts, dur, err)
	m.logging.logInsert(ctx, commonKind, len(manyParams), dur, err)

	return res, err
}

// workerMiddleware инструментирует обработку задач: извлекает trace-контекст из
// метаданных, открывает спан (SpanKindConsumer), пишет метрику и лог, перехватывает
// панику обработчика.
type workerMiddleware struct {
	tracer  *tracingCollector
	metrics *workMetrics
	logging *loggingCollector
}

func (*workerMiddleware) IsMiddleware() bool { return true }

func (m *workerMiddleware) Work(
	ctx context.Context,
	job *rivertype.JobRow,
	doInner func(context.Context) error,
) error {
	ctx = extractTrace(ctx, job.Metadata)
	ctx, span := m.tracer.startWork(ctx, job)
	start := time.Now()

	err := safeCall(func() error { return doInner(ctx) })

	dur := time.Since(start)
	m.tracer.end(span, err)
	m.metrics.record(ctx, job.Kind, job.Queue, dur, err)
	m.logging.logWork(ctx, job, dur, err)
	if isPanic(err) {
		m.metrics.recordPanic(ctx, job.Kind)
	}

	return err
}

// Compile-time checks: middleware реализуют ожидаемые интерфейсы River.
var (
	_ rivertype.JobInsertMiddleware = (*insertMiddleware)(nil)
	_ rivertype.WorkerMiddleware    = (*workerMiddleware)(nil)
)

// safeCall вызывает call, перехватывая панику и оборачивая её в panicError со
// снятым стек-трейсом. Паника обработчика задачи трактуется как ошибка работы:
// попадает в статус спана, метрику и лог, после чего возвращается River как
// обычная ошибка — задача уходит в retry по штатной политике клиента.
func safeCall(call func() error) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = &panicError{value: p, stack: debug.Stack()}
		}
	}()
	return call()
}

type panicError struct {
	value any
	stack []byte
}

func (e *panicError) Error() string {
	return fmt.Sprintf("panic recovered: %v", e.value)
}

// Stack возвращает стек-трейс, снятый в момент паники.
func (e *panicError) Stack() []byte {
	return e.stack
}

// Unwrap раскрывает исходную ошибку, если паника произошла со значением error
// (поддержка errors.Is/errors.As).
func (e *panicError) Unwrap() error {
	if err, ok := e.value.(error); ok {
		return err
	}
	return nil
}

// isPanic сообщает, является ли ошибка перехваченной паникой (см. safeCall).
func isPanic(err error) bool {
	var pe *panicError
	return errors.As(err, &pe)
}
