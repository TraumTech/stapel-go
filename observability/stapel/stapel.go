package stapelobservability

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/TraumTech/stapel-go"
	"github.com/TraumTech/stapel-go/observability"
	"github.com/TraumTech/stapel-go/observability/otel"
	"github.com/TraumTech/stapel-go/observability/prometheus"
	"github.com/TraumTech/stapel-go/observability/sentry"
	"github.com/TraumTech/stapel-go/observability/zerolog"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel/trace"
)

// Переменные окружения для конфигурации.
const (
	EnvLogLevel    = "OBSERVABILITY_LOG_LEVEL"    // DEBUG, INFO, WARN, ERROR
	EnvLogEncoding = "OBSERVABILITY_LOG_ENCODING" // JSON, PLAIN

	EnvMetricsPort             = "OBSERVABILITY_METRICS_PORT"              // порт Prometheus HTTP сервера (по умолчанию 8003)
	EnvMetricsPath             = "OBSERVABILITY_METRICS_PATH"              // путь endpoint метрик (по умолчанию /metrics)
	EnvMetricsOpenMetrics      = "OBSERVABILITY_METRICS_OPENMETRICS"       // согласование формата OpenMetrics в /metrics (true/false, по умолчанию false)
	EnvMetricsNativeHistograms = "OBSERVABILITY_METRICS_NATIVE_HISTOGRAMS" // native histograms для гистограмм (true/false, по умолчанию false)
	EnvMetricsVMHistograms     = "OBSERVABILITY_METRICS_VM_HISTOGRAMS"     // гистограммы в формате VictoriaMetrics (vmrange) вместо классических бакетов (true/false, по умолчанию false)

	EnvOTLPGRPCEndpoint = "OBSERVABILITY_OTLP_GRPC_ENDPOINT"
	EnvOTLPGRPCInsecure = "OBSERVABILITY_OTLP_GRPC_INSECURE"
	EnvOTLPGRPCHeaders  = "OBSERVABILITY_OTLP_GRPC_HEADERS"
	EnvTraceSampleRate  = "OBSERVABILITY_TRACE_SAMPLE_RATE" // доля сэмплирования трассировок (0.0–1.0, по умолчанию 1.0)

	EnvSentryDSN     = "OBSERVABILITY_SENTRY_DSN"     // DSN проекта Sentry; пустой — интеграция выключена
	EnvSentryEnabled = "OBSERVABILITY_SENTRY_ENABLED" // включение интеграции Sentry (true/false, по умолчанию true при заданном DSN)
)

// ErrServiceNameRequired — имя сервиса не задано ни платформой, ни опцией.
var ErrServiceNameRequired = errors.New("stapelobservability: service name is not set: outside the platform pass WithServiceName (in a pod it comes from STAPEL_SERVICE)")

// Option конфигурирует создание Observer.
type Option func(*options)

const (
	defaultMetricsPort = "8003"
	defaultMetricsPath = "/metrics"
	defaultEnvironment = "local"
)

type options struct {
	serviceName       string
	environment       string
	logLevel          *observability.Level
	logEncoding       *observability.LogEncoding
	metricsPort       *string
	metricsPath       *string
	registry          *prometheus.Registry
	tracer            trace.Tracer
	sampleRate        *float64
	hooks             []observability.LogHook
	fields            []observability.Field
	enableOpenMetrics *bool
	nativeHistograms  *bool
	vmHistograms      *bool
	sentryOpts        []observabilitysentry.Option
	appVersion        string
}

// WithServiceName задаёт имя сервиса.
// Приоритет: опция > STAPEL_SERVICE; без обоих New возвращает ErrServiceNameRequired.
func WithServiceName(name string) Option {
	return func(o *options) {
		o.serviceName = name
	}
}

// WithEnvironment задаёт окружение.
// Приоритет: опция > STAPEL_ENVIRONMENT > "local".
func WithEnvironment(environment string) Option {
	return func(o *options) {
		o.environment = environment
	}
}

// WithLogLevel задаёт уровень логирования.
// Приоритет: опция > OBSERVABILITY_LOG_LEVEL > LevelInfo.
func WithLogLevel(level observability.Level) Option {
	return func(o *options) {
		o.logLevel = &level
	}
}

// WithLogEncoding задаёт формат вывода логов (JSON или Plain).
// Приоритет: опция > OBSERVABILITY_LOG_ENCODING > JSON.
func WithLogEncoding(enc observability.LogEncoding) Option {
	return func(o *options) {
		o.logEncoding = &enc
	}
}

// WithMetricsPort задаёт порт Prometheus HTTP сервера.
// Приоритет: опция > OBSERVABILITY_METRICS_PORT > 8003.
func WithMetricsPort(port string) Option {
	return func(o *options) {
		o.metricsPort = &port
	}
}

// WithMetricsPath задаёт путь endpoint метрик.
// Приоритет: опция > OBSERVABILITY_METRICS_PATH > /metrics.
func WithMetricsPath(path string) Option {
	return func(o *options) {
		o.metricsPath = &path
	}
}

// WithTraceSampleRate задаёт долю сэмплирования трассировок (0.0–1.0).
// Используется ParentBased сэмплер: входящие трейсы наследуют решение родителя,
// для корневых спанов применяется TraceIDRatioBased с указанной долей.
// Приоритет: опция > OBSERVABILITY_TRACE_SAMPLE_RATE > 1.0 (все трассировки).
func WithTraceSampleRate(rate float64) Option {
	return func(o *options) {
		o.sampleRate = &rate
	}
}

// WithLogHook добавляет хук, который вызывается при каждом событии логирования.
// Можно вызывать несколько раз — хуки накапливаются.
func WithLogHook(hook observability.LogHook) Option {
	return func(o *options) {
		o.hooks = append(o.hooks, hook)
	}
}

// WithField добавляет поле к каждой записи лога и атрибут к каждому спану трейсера.
func WithField(key string, val any) Option {
	return func(o *options) {
		o.fields = append(o.fields, observability.Any(key, val))
	}
}

// WithFields добавляет набор полей к каждой записи лога и атрибутов к каждому спану трейсера.
func WithFields(m map[string]any) Option {
	return func(o *options) {
		for k, v := range m {
			o.fields = append(o.fields, observability.Any(k, v))
		}
	}
}

// WithRegistry задаёт собственный реестр Prometheus для регистрации метрик и отдачи через /metrics.
// Полезно, когда сервис встраивается в систему с уже существующим реестром, а также в тестах,
// чтобы изолировать регистрации между экземплярами Observer.
// По умолчанию используется prometheus.DefaultRegisterer / DefaultGatherer.
func WithRegistry(r *prometheus.Registry) Option {
	return func(o *options) {
		o.registry = r
	}
}

// WithEnableOpenMetrics включает согласование формата OpenMetrics в promhttp-обработчике /metrics.
// Приоритет: опция > OBSERVABILITY_METRICS_OPENMETRICS > false (классический текстовый формат Prometheus).
func WithEnableOpenMetrics(enable bool) Option {
	return func(o *options) {
		o.enableOpenMetrics = &enable
	}
}

// WithNativeHistograms включает native histograms для всех Prometheus-гистограмм
// в режиме dual-emission: вместе с классическими бакетами (le) эмитится нативное
// представление. Безопасно для существующих дашбордов; требует бэкенда с
// поддержкой native histograms (Thanos, Prometheus с
// --enable-feature=native-histograms, Mimir).
// Приоритет: опция > OBSERVABILITY_METRICS_NATIVE_HISTOGRAMS > false.
func WithNativeHistograms(enable bool) Option {
	return func(o *options) {
		o.nativeHistograms = &enable
	}
}

// WithVMHistograms переводит гистограммы в формат VictoriaMetrics (vmrange):
// авто-бакеты без предопределённых границ, эмитятся только непустые, экспозиция
// текстовая — работает с любым скрейпером без protobuf. Классические le-бакеты
// при этом не эмитятся; требует VictoriaMetrics на стороне хранилища
// (histogram_quantile MetricsQL понимает vmrange). Имеет приоритет над
// WithNativeHistograms.
// Приоритет: опция > OBSERVABILITY_METRICS_VM_HISTOGRAMS > false.
func WithVMHistograms(enable bool) Option {
	return func(o *options) {
		o.vmHistograms = &enable
	}
}

// WithTracer задаёт готовый OpenTelemetry трейсер.
// Если не указан, создаётся TracerProvider с OTLP gRPC exporter,
// который читает переменные окружения:
//   - OBSERVABILITY_OTLP_GRPC_ENDPOINT — адрес OTLP gRPC collector (по умолчанию localhost:4317)
//   - OBSERVABILITY_OTLP_GRPC_INSECURE — отключить TLS ("true")
//   - OBSERVABILITY_OTLP_GRPC_HEADERS  — заголовки в формате "key=value,key2=value2"
func WithTracer(tracer trace.Tracer) Option {
	return func(o *options) {
		o.tracer = tracer
	}
}

// WithSentry задаёт опции интеграции Sentry (уровни capture/breadcrumb и т.д.).
// Интеграция активируется только при заданном OBSERVABILITY_SENTRY_DSN
// (и OBSERVABILITY_SENTRY_ENABLED != false). Без DSN опция не имеет эффекта —
// логгер не оборачивается, накладных расходов нет.
//
// Ошибки и Fatal-логи уходят в Sentry как события (CaptureException при наличии
// поля error, иначе CaptureMessage), Info/Warn — как breadcrumbs.
func WithSentry(opts ...observabilitysentry.Option) Option {
	return func(o *options) {
		o.sentryOpts = opts
	}
}

// WithAppVersion задаёт версию приложения. Если задана (непустая строка),
// метрика app_up дополняется лейблом app_version с этим значением, а при
// включённой интеграции Sentry версия передаётся как Release.
func WithAppVersion(version string) Option {
	return func(o *options) {
		o.appVersion = version
	}
}

// New создаёт Observer со стандартными реализациями:
// zerolog логгер, Prometheus метрики (реестр по умолчанию), OpenTelemetry трейсер (OTLP gRPC).
//
// Конструктор только конфигурирует компоненты, но не запускает фоновые сервисы.
// Для запуска фоновых сервисов вызовите go obs.Run(ctx).
// Run блокируется до завершения ctx, после чего выполняет graceful shutdown.
//
// Конфигурация логгера и трейсера определяется через опции или переменные окружения.
// Приоритет: опция > переменная окружения > значение по умолчанию.
//
//	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
//	defer cancel()
//
// Имя сервиса, окружение и координаты выкатки берутся из переменных, которые
// платформа кладёт в под; вне платформы имя сервиса задаётся WithServiceName.
//
//	obs, err := stapelobservability.New()
//	go obs.Run(ctx)
func New(opts ...Option) (observability.Observer, error) {
	o := &options{}
	for _, opt := range opts {
		opt(o)
	}

	rt := stapel.FromEnv()
	serviceName := cmp.Or(o.serviceName, rt.Service)
	if serviceName == "" {
		return nil, ErrServiceNameRequired
	}
	environment := cmp.Or(o.environment, rt.Environment, defaultEnvironment)
	coords := coordinatesOf(rt)

	level := logLevelFromEnv()
	if o.logLevel != nil {
		level = *o.logLevel
	}

	encoding := logEncodingFromEnv()
	if o.logEncoding != nil {
		encoding = *o.logEncoding
	}

	setupPropagation()

	var (
		tracer       trace.Tracer
		shutdownFunc func(context.Context) error
	)

	if o.tracer != nil {
		tracer = o.tracer
		shutdownFunc = func(context.Context) error { return nil }
	} else {
		sampleRate := traceSampleRateFromEnv()
		if o.sampleRate != nil {
			sampleRate = *o.sampleRate
		}

		tp, err := newTracerProvider(serviceName, environment, sampleRate, coords)
		if err != nil {
			return nil, err
		}
		tracer = tp.Tracer(serviceName)
		shutdownFunc = tp.Shutdown
	}

	var logger observability.Logger = observabilityzerolog.NewLogger(observabilityzerolog.Config{
		Level:    level,
		Encoding: encoding,
	})

	// Декоратор Sentry ставится самым внутренним логгером, чтобы видеть весь
	// обогащённый контекст (service, environment, trace_id и т.д.) и объект ошибки.
	sentryFlush := func(context.Context) error { return nil }
	if dsn := sentryDSNFromEnv(); dsn != "" && sentryEnabledFromEnv() {
		flush, err := observabilitysentry.Init(observabilitysentry.Config{
			DSN:         dsn,
			Environment: environment,
			Release:     o.appVersion,
		})
		if err != nil {
			return nil, fmt.Errorf("sentry init: %w", err)
		}
		sentryFlush = flush
		logger = observabilitysentry.WrapLogger(logger, o.sentryOpts...)
	}

	var (
		registerer = prometheus.DefaultRegisterer
		gatherer   = prometheus.DefaultGatherer
	)
	if o.registry != nil {
		registerer = o.registry
		gatherer = o.registry
	}

	nativeHistograms := nativeHistogramsFromEnv()
	if o.nativeHistograms != nil {
		nativeHistograms = *o.nativeHistograms
	}

	vmHistograms := vmHistogramsFromEnv()
	if o.vmHistograms != nil {
		vmHistograms = *o.vmHistograms
	}

	metricsOpts := []observabilityprometheus.Option{
		observabilityprometheus.WithTraceContextExtractor(traceContextExtractor),
	}
	if nativeHistograms {
		metricsOpts = append(metricsOpts, observabilityprometheus.WithNativeHistograms())
	}
	if vmHistograms {
		metricsOpts = append(metricsOpts, observabilityprometheus.WithVMHistograms())
	}

	metrics := observabilityprometheus.New(registerer, metricsOpts...)
	tr := observabilityotel.New(tracer)

	metricsPort := metricsPortFromEnv()
	if o.metricsPort != nil {
		metricsPort = *o.metricsPort
	}

	metricsPath := metricsPathFromEnv()
	if o.metricsPath != nil {
		metricsPath = *o.metricsPath
	}

	enableOpenMetrics := enableOpenMetricsFromEnv()
	if o.enableOpenMetrics != nil {
		enableOpenMetrics = *o.enableOpenMetrics
	}

	// Координаты подписывают экспозицию целиком (OBS-09): гатерер, а не
	// SDK-обогащение — иначе runtime-метрики остались бы без подписи.
	exposed := gatherer
	if labels := coords.metricLabels(); len(labels) > 0 {
		exposed = labeledGatherer{Gatherer: gatherer, labels: labels}
	}

	mux := http.NewServeMux()
	mux.Handle(metricsPath, promhttp.HandlerFor(exposed, promhttp.HandlerOpts{
		Registry:          registerer,
		EnableOpenMetrics: enableOpenMetrics,
	}))

	metricsSrv := &http.Server{
		Addr:    ":" + metricsPort,
		Handler: mux,
	}

	obsOpts := []observability.ObserverOption{
		observability.WithTraceContextExtractor(traceContextExtractor),
		observability.WithLifecycle(run(metricsSrv), close_(metricsSrv, shutdownFunc, sentryFlush)),
	}
	if o.appVersion != "" {
		obsOpts = append(obsOpts, observability.WithAppVersion(o.appVersion))
	}

	obs := observability.New(serviceName, environment, logger, metrics, tr, obsOpts...)

	if fields := coords.logFields(); len(fields) > 0 {
		obs = obs.WithLogFields(fields)
	}
	for _, f := range o.fields {
		obs = obs.WithField(f.Key(), f.Value())
	}
	for _, hook := range o.hooks {
		obs = obs.WithLogHook(hook)
	}

	return obs, nil
}

func traceContextExtractor(ctx context.Context) (string, string) {
	span := trace.SpanFromContext(ctx)
	sc := span.SpanContext()
	if !sc.IsValid() {
		return "", ""
	}
	return sc.TraceID().String(), sc.SpanID().String()
}

func run(metricsSrv *http.Server) func(context.Context) <-chan error {
	return func(ctx context.Context) <-chan error {
		errCh := make(chan error, 1)
		go func() {
			if err := metricsSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errCh <- err
			}
		}()
		return errCh
	}
}

func close_(metricsSrv *http.Server, shutdownFunc, sentryFlush func(ctx context.Context) error) func(ctx context.Context) error {
	return func(ctx context.Context) error {
		var errs []error
		if err := metricsSrv.Shutdown(ctx); err != nil && !errors.Is(err, context.Canceled) {
			errs = append(errs, fmt.Errorf("prometheus metrics server shutdown: %w", err))
		}
		if err := shutdownFunc(ctx); err != nil && !errors.Is(err, context.Canceled) {
			errs = append(errs, fmt.Errorf("tracer shutdown: %w", err))
		}
		if err := sentryFlush(ctx); err != nil && !errors.Is(err, context.Canceled) {
			errs = append(errs, fmt.Errorf("sentry flush: %w", err))
		}
		return errors.Join(errs...)
	}
}
