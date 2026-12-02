//go:build integration

package river_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivermigrate"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/TraumTech/stapel-go/observability"
	"github.com/TraumTech/stapel-go/observability/apitest"
	"github.com/TraumTech/stapel-go/observability/river"
)

const postgresImage = "postgres:16-alpine"

// Очереди для каждого сценария — все обслуживаются одним общим клиентом.
const (
	queueOK    = "it_ok"
	queueErr   = "it_err"
	queuePanic = "it_panic"
	queueTrace = "it_trace"
)

// Общий клиент River и его наблюдатель поднимаются один раз в TestMain. Один
// долгоживущий клиент (вместо клиента-на-тест) избегает гонок lifecycle на общей
// БД: рваный старт/стоп нескольких клиентов на одной схеме делал фетч задач
// флаки. Метрики/спаны/логи общие — тесты сверяются по своим kind/queue.
var (
	sharedObs   observability.Observer
	sharedLog   *apitest.Logger
	sharedMet   *apitest.Metrics
	sharedTrace *apitest.Tracer
	sharedRiver *river.Client[pgx.Tx]

	// traceSeen получает trace-значение, восстановленное worker'ом из метаданных.
	traceSeen = make(chan string, 1)

	// Диспетчер событий: по Kind задачи направляет событие завершения ожидающему тесту.
	eventMu   sync.Mutex
	eventSubs = make(map[string]chan *river.Event)
)

func TestMain(m *testing.M) {
	ctx := context.Background()

	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        postgresImage,
			ExposedPorts: []string{"5432/tcp"},
			Env: map[string]string{
				"POSTGRES_USER":     "river",
				"POSTGRES_PASSWORD": "river",
				"POSTGRES_DB":       "river",
			},
			WaitingFor: wait.ForAll(
				wait.ForListeningPort("5432/tcp"),
				wait.ForLog("database system is ready to accept connections").
					WithOccurrence(2),
			).WithStartupTimeout(90 * time.Second),
		},
		Started: true,
	})
	if err != nil {
		fatal("start postgres: %v", err)
	}

	host, err := container.Host(ctx)
	if err != nil {
		fatal("container host: %v", err)
	}
	port, err := container.MappedPort(ctx, "5432/tcp")
	if err != nil {
		fatal("mapped port: %v", err)
	}

	dsn := fmt.Sprintf("postgres://river:river@%s:%s/river?sslmode=disable", host, port.Port())
	poolCfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		fatal("parse pool config: %v", err)
	}
	// River держит выделенные соединения (notifier, elector, per-queue producer,
	// completer). Дефолтного размера пула (~8) не хватает на несколько очередей —
	// фетч задач встаёт. Берём запас.
	poolCfg.MaxConns = 25
	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		fatal("pgxpool: %v", err)
	}

	migrator, err := rivermigrate.New(riverpgxv5.New(pool), nil)
	if err != nil {
		fatal("migrator: %v", err)
	}
	if _, err := migrator.Migrate(ctx, rivermigrate.DirectionUp, nil); err != nil {
		fatal("migrate: %v", err)
	}

	sharedLog = &apitest.Logger{}
	sharedMet = apitest.NewMetrics()
	sharedTrace = &apitest.Tracer{}
	sharedObs = observability.New("integration", "test", sharedLog, sharedMet, sharedTrace)

	workers := river.NewWorkers()
	river.AddWorker(workers, &okWorker{})
	river.AddWorker(workers, &errWorker{})
	river.AddWorker(workers, &panicWorker{})
	river.AddWorker(workers, &traceWorker{})

	sharedRiver, err = river.NewClient(riverpgxv5.New(pool), &river.Config{
		Queues: map[string]river.QueueConfig{
			queueOK:    {MaxWorkers: 2},
			queueErr:   {MaxWorkers: 2},
			queuePanic: {MaxWorkers: 2},
			queueTrace: {MaxWorkers: 2},
		},
		Workers:    workers,
		Middleware: observabilityriver.NewMiddleware(sharedObs),
		// Частый поллинг — чтобы тесты не ждали дефолтный интервал фетча.
		FetchPollInterval: 100 * time.Millisecond,
	})
	if err != nil {
		fatal("river.NewClient: %v", err)
	}

	// Подписка до Start — чтобы не потерять ранние события; диспетчер раздаёт их тестам.
	events, cancelSub := sharedRiver.Subscribe(river.EventKindJobCompleted, river.EventKindJobFailed)
	go dispatchEvents(events)

	// ctx, переданный в Start, — базовый контекст жизни клиента: его отмена
	// останавливает клиент. Поэтому передаём долгоживущий context.Background(),
	// а останавливаем явным Stop ниже — иначе клиент выключится сразу после старта.
	if err := sharedRiver.Start(context.Background()); err != nil {
		fatal("client.Start: %v", err)
	}

	code := m.Run()

	stopCtx, cancelStop := context.WithTimeout(ctx, 15*time.Second)
	_ = sharedRiver.Stop(stopCtx)
	cancelStop()
	cancelSub()
	pool.Close()
	if err := testcontainers.TerminateContainer(container); err != nil {
		fmt.Fprintf(os.Stderr, "terminate postgres: %v\n", err)
	}
	os.Exit(code)
}

func fatal(format string, args ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", args...)
	os.Exit(1)
}

// dispatchEvents направляет событие завершения задачи каналу, зарегистрированному
// под её Kind. Завершается, когда Subscribe закрывает канал (на остановке клиента).
func dispatchEvents(events <-chan *river.Event) {
	for ev := range events {
		if ev == nil || ev.Job == nil {
			continue
		}
		eventMu.Lock()
		ch := eventSubs[ev.Job.Kind]
		eventMu.Unlock()
		if ch != nil {
			select {
			case ch <- ev:
			default:
			}
		}
	}
}

// expectKind регистрирует ожидание события завершения для задачи указанного Kind.
// Вызывать до вставки задачи.
func expectKind(kind string) <-chan *river.Event {
	ch := make(chan *river.Event, 1)
	eventMu.Lock()
	eventSubs[kind] = ch
	eventMu.Unlock()
	return ch
}

// awaitJob ждёт событие завершения задачи. Возврат события означает, что
// work-unit (включая finish worker-middleware: метрики/спаны/логи) полностью
// отработал, поэтому после него их можно читать без гонки.
func awaitJob(t *testing.T, ch <-chan *river.Event) *river.Event {
	t.Helper()
	select {
	case ev := <-ch:
		require.NotNil(t, ev, "событие завершения")
		return ev
	case <-time.After(20 * time.Second):
		t.Fatal("задача не была обработана")
		return nil
	}
}

// --- job args / workers ---

type okArgs struct{}

func (okArgs) Kind() string { return "it_ok_job" }

type okWorker struct{ river.WorkerDefaults[okArgs] }

func (*okWorker) Work(context.Context, *river.Job[okArgs]) error { return nil }

type errArgs struct{}

func (errArgs) Kind() string { return "it_err_job" }

type errWorker struct{ river.WorkerDefaults[errArgs] }

func (*errWorker) Work(context.Context, *river.Job[errArgs]) error {
	return errors.New("intentional worker failure")
}

type panicArgs struct{}

func (panicArgs) Kind() string { return "it_panic_job" }

type panicWorker struct {
	river.WorkerDefaults[panicArgs]
}

func (*panicWorker) Work(context.Context, *river.Job[panicArgs]) error {
	panic("intentional worker panic")
}

type traceArgs struct{}

func (traceArgs) Kind() string { return "it_trace_job" }

type traceWorker struct {
	river.WorkerDefaults[traceArgs]
}

func (*traceWorker) Work(ctx context.Context, _ *river.Job[traceArgs]) error {
	v, _ := ctx.Value(propCtxKey{}).(string)
	traceSeen <- v
	return nil
}

// --- tests ---

// TestJobLifecycle: реальная вставка → обработка задачи через инструментированный
// клиент. Проверяет, что insert- и worker-middleware записали метрики, спаны и логи.
func TestJobLifecycle(t *testing.T) {
	done := expectKind("it_ok_job")

	_, err := sharedRiver.Insert(context.Background(), okArgs{}, &river.InsertOpts{Queue: queueOK})
	require.NoError(t, err, "Insert")

	ev := awaitJob(t, done)
	require.Equal(t, river.EventKindJobCompleted, ev.Kind, "задача должна успешно завершиться")

	// Insert: метрика, гистограмма длительности, спан-producer, лог.
	insertJobs := sharedMet.Counters["river_insert_jobs_total"]
	require.NotNil(t, insertJobs, "river_insert_jobs_total")
	assert.True(t, hasAttrs(insertJobs.Calls, map[string]string{"kind": "it_ok_job", "status": "ok"}),
		"insert ok для it_ok_job")
	assert.NotEmpty(t, sharedMet.Histograms["river_insert_duration_seconds"].Calls, "длительность insert")

	// Work: метрика, гистограмма, спан-consumer, лог.
	workJobs := sharedMet.Counters["river_work_jobs_total"]
	require.NotNil(t, workJobs, "river_work_jobs_total")
	assert.True(t, hasAttrs(workJobs.Calls, map[string]string{"kind": "it_ok_job", "queue": queueOK, "status": "ok"}),
		"work ok для it_ok_job")
	assert.NotEmpty(t, sharedMet.Histograms["river_work_duration_seconds"].Calls, "длительность work")

	assert.True(t, hasSpan(sharedTrace, func(s *apitest.SpanRecord) bool {
		return s.Name == "river insert it_ok_job" &&
			s.Kind == observability.SpanKindProducer &&
			s.Status == observability.SpanStatusOK && s.Ended
	}), "спан insert producer OK")
	assert.True(t, hasSpan(sharedTrace, func(s *apitest.SpanRecord) bool {
		return s.Name == "river work it_ok_job" &&
			s.Kind == observability.SpanKindConsumer &&
			s.Attributes["river.queue"] == queueOK &&
			s.Status == observability.SpanStatusOK && s.Ended
	}), "спан work consumer OK")

	assert.True(t, hasLog(sharedLog, "river insert completed"), "лог insert completed")
	assert.True(t, hasLog(sharedLog, "river work completed"), "лог work completed")
}

// TestWorkerError: воркер возвращает ошибку. Проверяет, что worker-middleware
// фиксирует status=error в метрике, спане и логе. MaxAttempts=1 — без ретраев.
func TestWorkerError(t *testing.T) {
	done := expectKind("it_err_job")

	_, err := sharedRiver.Insert(context.Background(), errArgs{}, &river.InsertOpts{Queue: queueErr, MaxAttempts: 1})
	require.NoError(t, err, "Insert")

	awaitJob(t, done)

	workJobs := sharedMet.Counters["river_work_jobs_total"]
	require.NotNil(t, workJobs)
	assert.True(t, hasAttrs(workJobs.Calls, map[string]string{"kind": "it_err_job", "status": "error"}),
		"work error для it_err_job")

	assert.True(t, hasSpan(sharedTrace, func(s *apitest.SpanRecord) bool {
		return s.Name == "river work it_err_job" && s.Status == observability.SpanStatusError
	}), "спан work error")

	assert.True(t, hasLog(sharedLog, "river work failed"), "лог work failed")
}

// TestPanicRecovered: воркер паникует. Проверяет перехват паники worker-middleware:
// отдельный счётчик controller_panics_recovered_total и status=error.
func TestPanicRecovered(t *testing.T) {
	done := expectKind("it_panic_job")

	_, err := sharedRiver.Insert(context.Background(), panicArgs{}, &river.InsertOpts{Queue: queuePanic, MaxAttempts: 1})
	require.NoError(t, err, "Insert")

	awaitJob(t, done)

	panics := sharedMet.Counters[observability.ControllerPanicsMetric]
	require.NotNil(t, panics, "controller_panics_recovered_total")
	assert.True(t, hasAttrs(panics.Calls, map[string]string{
		observability.LabelController: "river",
		observability.LabelMethod:     "it_panic_job",
	}), "паника учтена с controller=river, method=it_panic_job")

	workJobs := sharedMet.Counters["river_work_jobs_total"]
	require.NotNil(t, workJobs)
	assert.True(t, hasAttrs(workJobs.Calls, map[string]string{"kind": "it_panic_job", "status": "error"}),
		"паника учтена как work error")
}

// TestTracePropagation: trace-контекст переживает реальный round-trip через
// JSON-метаданные задачи в Postgres. С установленным пропагатором insert кладёт
// значение в метаданные, а worker извлекает его в контекст обработчика.
func TestTracePropagation(t *testing.T) {
	observability.SetPropagator(kvPropagator{})
	t.Cleanup(func() { observability.SetPropagator(noopPropagator{}) })

	ctx := context.WithValue(context.Background(), propCtxKey{}, "trace-roundtrip")
	_, err := sharedRiver.Insert(ctx, traceArgs{}, &river.InsertOpts{Queue: queueTrace})
	require.NoError(t, err, "Insert")

	select {
	case got := <-traceSeen:
		assert.Equal(t, "trace-roundtrip", got, "worker должен восстановить trace-контекст из метаданных")
	case <-time.After(20 * time.Second):
		t.Fatal("задача не была обработана")
	}
}

// --- propagator для теста пропагации ---

type propCtxKey struct{}

const propHeader = "x-trace-test"

type kvPropagator struct{}

func (kvPropagator) Inject(ctx context.Context, c observability.TextMapCarrier) {
	if v, ok := ctx.Value(propCtxKey{}).(string); ok && v != "" {
		c.Set(propHeader, v)
	}
}

func (kvPropagator) Extract(ctx context.Context, c observability.TextMapCarrier) context.Context {
	if v := c.Get(propHeader); v != "" {
		return context.WithValue(ctx, propCtxKey{}, v)
	}
	return ctx
}

type noopPropagator struct{}

func (noopPropagator) Inject(context.Context, observability.TextMapCarrier) {}
func (noopPropagator) Extract(ctx context.Context, _ observability.TextMapCarrier) context.Context {
	return ctx
}

// --- helpers ---

func hasAttrs(calls []apitest.MetricCall, want map[string]string) bool {
	for _, c := range calls {
		got := make(map[string]string, len(c.Attrs))
		for _, a := range c.Attrs {
			got[a.Key] = a.Value
		}
		match := true
		for k, v := range want {
			if got[k] != v {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}

func hasSpan(tracer *apitest.Tracer, pred func(*apitest.SpanRecord) bool) bool {
	for _, s := range tracer.Spans {
		if pred(s) {
			return true
		}
	}
	return false
}

func hasLog(logger *apitest.Logger, msg string) bool {
	for _, e := range logger.Entries {
		if e.Msg == msg {
			return true
		}
	}
	return false
}
