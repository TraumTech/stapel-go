package observability

import (
	"context"
	"strings"
	"sync"
	"time"
)

// shutdownTimeout — максимальное время на graceful shutdown (closeFunc из
// WithLifecycle) после отмены контекста Run.
const shutdownTimeout = 5 * time.Second

// Runnable — фоновый процесс, управляемый жизненным циклом Observer.
// Сигнатура совпадает с Observer.Run, а значит подходит метод Run любого
// сервиса (например, LagReporter.Run из observabilityfranzgo). Процесс должен
// блокироваться до отмены ctx и возвращать nil при штатной остановке.
type Runnable func(ctx context.Context) error

// Observer агрегирует компоненты observability: логирование, метрики и трассировку.
// Управляет жизненным циклом фоновых сервисов через Run.
//
//	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
//	defer cancel()
//
//	obs.Register(lagReporter.Run)
//	go obs.Run(ctx)
type Observer interface {
	Logger
	Metrics
	Tracer

	Run(ctx context.Context) error

	// Register добавляет фоновые процессы в общий жизненный цикл Observer.
	// Зарегистрированные процессы запускаются при вызове Run в отдельных
	// горутинах и останавливаются при отмене ctx. Если процесс вернёт ошибку
	// до остановки, Run отменяет остальные процессы и завершается с этой ошибкой.
	// Регистрировать нужно до вызова Run; реестр общий с производными
	// (WithComponent и т.п.) Observer'ами.
	Register(runnables ...Runnable)

	ServiceName() string
	Environment() string

	// WithLogField добавляет поле к каждой записи лога.
	WithLogField(key string, val any) Observer
	// WithLogFields добавляет набор полей к каждой записи лога.
	WithLogFields(m map[string]any) Observer
	// WithTraceField добавляет атрибут к каждому создаваемому спану.
	WithTraceField(key string, val any) Observer
	// WithTraceFields добавляет набор атрибутов к каждому создаваемому спану.
	WithTraceFields(m map[string]any) Observer
	// WithField добавляет поле к логгеру и атрибут к каждому спану трейсера.
	WithField(key string, val any) Observer
	// WithFields добавляет набор полей к логгеру и атрибутов к каждому спану трейсера.
	WithFields(m map[string]any) Observer
	// WithComponent возвращает Observer, в котором логгер и трейсер
	// обогащены именем компонента. Метрики и жизненный цикл общие с родителем.
	WithComponent(name string) Observer
	// WithLogHook добавляет хук, вызываемый при каждом событии логирования.
	WithLogHook(hook LogHook) Observer
}

// ObserverOption конфигурирует Observer при создании.
type ObserverOption func(*observer)

// WithLifecycle задаёт функции запуска и остановки фоновых сервисов.
// run запускает фоновые процессы и возвращает канал ошибок; если канал сработает
// раньше ctx.Done(), Run завершится с этой ошибкой.
// closeFn вызывается при остановке (по отмене ctx или из-за ошибки сервиса)
// с независимым неотменённым контекстом с таймаутом на graceful shutdown;
// его ошибка возвращается из Run, если другой ошибки не было.
//
// Для отдельных фоновых процессов вместо run/closeFn можно использовать
// Observer.Register — он удобнее, когда сервисов несколько.
func WithLifecycle(run func(context.Context) <-chan error, closeFn func(context.Context) error) ObserverOption {
	return func(o *observer) {
		o.runFunc = run
		o.closeFunc = closeFn
	}
}

// WithAppVersion задаёт версию приложения. Если задана (непустая строка),
// метрика app_up дополняется лейблом app_version с этим значением.
func WithAppVersion(version string) ObserverOption {
	return func(o *observer) {
		o.appVersion = version
	}
}

// WithTraceContextExtractor задаёт функцию извлечения trace_id/span_id из контекста.
// Используется ctxLogger для автоматического обогащения лог-записей.
func WithTraceContextExtractor(fn TraceContextExtractor) ObserverOption {
	return func(o *observer) {
		o.traceExtractor = fn
	}
}

// lifecycle — общий для Observer и его производных реестр фоновых процессов,
// зарегистрированных через Register. Доступ к слайсу защищён мьютексом, т.к.
// регистрация и снятие снимка (в Run) могут идти из разных горутин.
type lifecycle struct {
	mu        sync.Mutex
	runnables []Runnable
}

func (l *lifecycle) add(runnables ...Runnable) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.runnables = append(l.runnables, runnables...)
}

func (l *lifecycle) snapshot() []Runnable {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.runnables) == 0 {
		return nil
	}
	out := make([]Runnable, len(l.runnables))
	copy(out, l.runnables)
	return out
}

// observer — конкретная реализация Observer.
type observer struct {
	Logger
	Metrics
	Tracer
	serviceName    string
	environment    string
	appVersion     string
	runFunc        func(context.Context) <-chan error
	closeFunc      func(context.Context) error
	traceExtractor TraceContextExtractor
	lifecycle      *lifecycle
}

// New создаёт новый Observer с переданными компонентами.
// Логгер и метрики автоматически обогащаются полями service и environment.
func New(serviceName, environment string, logger Logger, metrics Metrics, tracer Tracer, opts ...ObserverOption) Observer {
	o := &observer{
		Tracer:      tracer,
		serviceName: serviceName,
		environment: environment,
		lifecycle:   &lifecycle{},
	}

	for _, opt := range opts {
		opt(o)
	}

	o.Logger = withLoggerFields(
		newCtxLogger(logger, o.traceExtractor),
		[]Field{String("service", serviceName), String("environment", environment)},
	)
	o.Metrics = withMetricsFields(metrics, []KeyValue{
		{Key: "service", Value: serviceName},
		{Key: "environment", Value: environment},
	})

	return o
}

// Register добавляет фоновые процессы в общий жизненный цикл Observer.
// См. комментарий к одноимённому методу интерфейса Observer.
func (o *observer) Register(runnables ...Runnable) {
	o.lifecycle.add(runnables...)
}

// Run запускает фоновые сервисы и блокируется до завершения ctx,
// после чего выполняет graceful shutdown. Вызывать в отдельной горутине:
//
//	go obs.Run(ctx)
//
// Запускаются как сервисы из WithLifecycle, так и процессы, добавленные через
// Register. Если любой из них вернёт ошибку до отмены ctx, остальные
// останавливаются (через производный контекст), и Run завершается этой ошибкой.
// closeFunc из WithLifecycle вызывается в конце в любом случае; его ошибка
// возвращается, если другой ошибки не было.
func (o *observer) Run(ctx context.Context) error {
	labels := []string{"observability_version"}
	labelValues := []KeyValue{{Key: "observability_version", Value: Version()}}
	if o.appVersion != "" {
		labels = append(labels, "app_version")
		appVersion := strings.ReplaceAll(o.appVersion, "_", ".")
		appVersion = strings.ReplaceAll(appVersion, "-", ".")
		labelValues = append(labelValues, KeyValue{Key: "app_version", Value: appVersion})
	}
	o.Gauge(
		"app_up",
		WithHelp("1 if the application instance is running"),
		WithLabels(labels...),
	).Set(ctx, 1, labelValues...)

	o.emitSDKInfo(ctx, SDKVersions())

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		wg      sync.WaitGroup
		errOnce sync.Once
		runErr  error
	)
	// fail запоминает первую ошибку и отменяет runCtx, останавливая остальные
	// процессы. Ошибки после отмены ctx (штатная остановка) игнорируются.
	fail := func(err error) {
		if err == nil || runCtx.Err() != nil {
			return
		}
		errOnce.Do(func() {
			runErr = err
			cancel()
		})
	}

	for _, run := range o.lifecycle.snapshot() {
		wg.Add(1)
		go func(run Runnable) {
			defer wg.Done()
			fail(run(runCtx))
		}(run)
	}

	if o.runFunc != nil {
		errCh := o.runFunc(runCtx)
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case err := <-errCh:
				fail(err)
			case <-runCtx.Done():
			}
		}()
	}

	<-runCtx.Done()
	wg.Wait()

	if o.closeFunc != nil {
		// ctx к этому моменту уже отменён, поэтому shutdown выполняется на
		// независимом контексте с таймаутом — иначе Shutdown/flush компонентов
		// (HTTP-сервер метрик, батчер OTLP) прервутся мгновенно.
		closeCtx, cancelClose := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
		defer cancelClose()
		if err := o.closeFunc(closeCtx); err != nil && runErr == nil {
			runErr = err
		}
	}
	return runErr
}

// emitSDKInfo публикует версии модулей observability отдельной info-метрикой
// observability_sdk_info: по одной серии (со значением 1) на модуль, версия —
// в лейбле. Эмитится один раз при старте; кардинальность ограничена числом
// слинкованных SDK-модулей и числом версий в проде.
func (o *observer) emitSDKInfo(ctx context.Context, versions map[string]string) {
	g := o.Gauge(
		"observability_sdk_info",
		WithHelp("installed observability SDK module versions (always 1)"),
		WithLabels("module", "version"),
	)
	for module, version := range versions {
		g.Set(ctx, 1,
			KeyValue{Key: "module", Value: module},
			KeyValue{Key: "version", Value: version},
		)
	}
}

func (o *observer) ServiceName() string { return o.serviceName }
func (o *observer) Environment() string { return o.environment }

func (o *observer) derive(l Logger, t Tracer) *observer {
	return &observer{
		Logger:      l,
		Metrics:     o.Metrics,
		Tracer:      t,
		serviceName: o.serviceName,
		environment: o.environment,
		appVersion:  o.appVersion,
		runFunc:     o.runFunc,
		closeFunc:   o.closeFunc,
		lifecycle:   o.lifecycle,
	}
}

func (o *observer) WithLogField(key string, val any) Observer {
	return o.derive(withLoggerField(o.Logger, Any(key, val)), o.Tracer)
}

func (o *observer) WithLogFields(m map[string]any) Observer {
	var fields []Field
	for k, v := range m {
		fields = append(fields, Any(k, v))
	}
	return o.derive(withLoggerFields(o.Logger, fields), o.Tracer)
}

func (o *observer) WithTraceField(key string, val any) Observer {
	return o.derive(o.Logger, withTracerField(o.Tracer, Any(key, val)))
}

func (o *observer) WithTraceFields(m map[string]any) Observer {
	var fields []Field
	for k, v := range m {
		fields = append(fields, Any(k, v))
	}
	return o.derive(o.Logger, withTracerFields(o.Tracer, fields))
}

func (o *observer) WithField(key string, val any) Observer {
	f := Any(key, val)
	return o.derive(withLoggerField(o.Logger, f), withTracerField(o.Tracer, f))
}

func (o *observer) WithFields(m map[string]any) Observer {
	var fields []Field
	for k, v := range m {
		fields = append(fields, Any(k, v))
	}
	return o.derive(withLoggerFields(o.Logger, fields), withTracerFields(o.Tracer, fields))
}

func (o *observer) WithComponent(name string) Observer {
	return o.WithField("component", name)
}

func (o *observer) WithLogHook(hook LogHook) Observer {
	return o.derive(WithLogHook(o.Logger, hook), o.Tracer)
}
