package apitest

import (
	"context"
	"fmt"
	"sync"

	"github.com/TraumTech/stapel-go/observability"
)

// --- Logger ---

// LogEntry хранит одну запись лога.
type LogEntry struct {
	Level  string // "debug", "info", "warn", "error", "fatal"
	Msg    string
	Fields []observability.Field
}

// Logger — mock-реализация api.Logger, записывающая все вызовы.
type Logger struct {
	mu      sync.Mutex
	Entries []LogEntry
}

func (l *Logger) record(level, msg string, fields []observability.Field) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.Entries = append(l.Entries, LogEntry{Level: level, Msg: msg, Fields: fields})
}

func (l *Logger) Debug(ctx context.Context, msg string, fields ...observability.Field) {
	l.record("debug", msg, fields)
}
func (l *Logger) Debugf(ctx context.Context, format string, args ...any) {
	l.record("debug", fmt.Sprintf(format, args...), nil)
}
func (l *Logger) Info(ctx context.Context, msg string, fields ...observability.Field) {
	l.record("info", msg, fields)
}
func (l *Logger) Infof(ctx context.Context, format string, args ...any) {
	l.record("info", fmt.Sprintf(format, args...), nil)
}
func (l *Logger) Warn(ctx context.Context, msg string, fields ...observability.Field) {
	l.record("warn", msg, fields)
}
func (l *Logger) Warnf(ctx context.Context, format string, args ...any) {
	l.record("warn", fmt.Sprintf(format, args...), nil)
}
func (l *Logger) Error(ctx context.Context, msg string, fields ...observability.Field) {
	l.record("error", msg, fields)
}
func (l *Logger) Errorf(ctx context.Context, format string, args ...any) {
	l.record("error", fmt.Sprintf(format, args...), nil)
}
func (l *Logger) Fatal(ctx context.Context, msg string, fields ...observability.Field) {
	l.record("fatal", msg, fields)
}
func (l *Logger) Fatalf(ctx context.Context, format string, args ...any) {
	l.record("fatal", fmt.Sprintf(format, args...), nil)
}
func (l *Logger) Log(ctx context.Context, level observability.Level, msg string, fields ...observability.Field) {
	l.record(levelToString(level), msg, fields)
}
func (l *Logger) Logf(ctx context.Context, level observability.Level, format string, args ...any) {
	l.record(levelToString(level), fmt.Sprintf(format, args...), nil)
}

func levelToString(level observability.Level) string {
	switch level {
	case observability.LevelDebug:
		return "debug"
	case observability.LevelInfo:
		return "info"
	case observability.LevelWarn:
		return "warn"
	case observability.LevelError:
		return "error"
	default:
		return "debug"
	}
}

// --- Tracer ---

// SpanRecord хранит данные одного спана.
type SpanRecord struct {
	Name       string
	Kind       observability.SpanKind
	Attributes map[string]any
	Status     observability.SpanStatusCode
	StatusDesc string
	Errors     []error
	Ended      bool
	// Links — число запрошенных при Start links (len(SpanConfig.Links)). Mock не
	// извлекает span-контекст из контекстов, поэтому хранит только счётчик.
	Links int
}

// Span — mock-реализация api.Span.
type Span struct {
	Record *SpanRecord
}

func (s *Span) End() {
	s.Record.Ended = true
}

func (s *Span) SetName(name string) {
	s.Record.Name = name
}

func (s *Span) SetAttributes(attrs ...observability.Field) {
	for _, f := range attrs {
		s.Record.Attributes[f.Key()] = f.Value()
	}
}

func (s *Span) RecordError(err error) {
	s.Record.Errors = append(s.Record.Errors, err)
}

func (s *Span) SetStatus(code observability.SpanStatusCode, description string) {
	s.Record.Status = code
	s.Record.StatusDesc = description
}

// Tracer — mock-реализация api.Tracer, записывающая все спаны.
type Tracer struct {
	mu    sync.Mutex
	Spans []*SpanRecord
}

func (t *Tracer) Start(ctx context.Context, name string, opts ...observability.SpanOption) (context.Context, observability.Span) {
	cfg := observability.SpanConfig{}
	for _, opt := range opts {
		opt(&cfg)
	}

	record := &SpanRecord{
		Name:       name,
		Kind:       cfg.Kind,
		Attributes: make(map[string]any),
		Links:      len(cfg.Links),
	}

	t.mu.Lock()
	t.Spans = append(t.Spans, record)
	t.mu.Unlock()

	return ctx, &Span{Record: record}
}

// --- Metrics ---

// MetricCall хранит один вызов метрики.
type MetricCall struct {
	Value float64
	Attrs []observability.KeyValue
}

// Counter — mock-реализация api.Counter.
type Counter struct {
	mu    sync.Mutex
	Calls []MetricCall
}

func (c *Counter) Inc(ctx context.Context, attrs ...observability.KeyValue) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.Calls = append(c.Calls, MetricCall{Value: 1, Attrs: attrs})
}

func (c *Counter) Add(ctx context.Context, value float64, attrs ...observability.KeyValue) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.Calls = append(c.Calls, MetricCall{Value: value, Attrs: attrs})
}

func (c *Counter) CallCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.Calls)
}

// Gauge — mock-реализация api.Gauge.
type Gauge struct {
	mu    sync.Mutex
	Calls []MetricCall
}

func (g *Gauge) Set(ctx context.Context, value float64, attrs ...observability.KeyValue) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.Calls = append(g.Calls, MetricCall{Value: value, Attrs: attrs})
}

func (g *Gauge) Add(ctx context.Context, value float64, attrs ...observability.KeyValue) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.Calls = append(g.Calls, MetricCall{Value: value, Attrs: attrs})
}

func (g *Gauge) CallCount() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.Calls)
}

// Histogram — mock-реализация api.Histogram.
type Histogram struct {
	mu    sync.Mutex
	Calls []MetricCall
}

func (h *Histogram) Observe(ctx context.Context, value float64, attrs ...observability.KeyValue) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.Calls = append(h.Calls, MetricCall{Value: value, Attrs: attrs})
}

func (h *Histogram) CallCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.Calls)
}

// Metrics — mock-реализация api.Metrics, сохраняющая созданные метрики по имени.
type Metrics struct {
	mu         sync.Mutex
	Counters   map[string]*Counter
	Gauges     map[string]*Gauge
	Histograms map[string]*Histogram
}

// NewMetrics создаёт Metrics с инициализированными мапами.
func NewMetrics() *Metrics {
	return &Metrics{
		Counters:   make(map[string]*Counter),
		Gauges:     make(map[string]*Gauge),
		Histograms: make(map[string]*Histogram),
	}
}

func (m *Metrics) Counter(name string, _ ...observability.MetricOption) observability.Counter {
	m.mu.Lock()
	defer m.mu.Unlock()
	if c, ok := m.Counters[name]; ok {
		return c
	}
	c := &Counter{}
	m.Counters[name] = c
	return c
}

func (m *Metrics) Gauge(name string, _ ...observability.MetricOption) observability.Gauge {
	m.mu.Lock()
	defer m.mu.Unlock()
	if g, ok := m.Gauges[name]; ok {
		return g
	}
	g := &Gauge{}
	m.Gauges[name] = g
	return g
}

func (m *Metrics) Histogram(name string, _ ...observability.MetricOption) observability.Histogram {
	m.mu.Lock()
	defer m.mu.Unlock()
	if h, ok := m.Histograms[name]; ok {
		return h
	}
	h := &Histogram{}
	m.Histograms[name] = h
	return h
}

// --- Observer ---

// Observer — mock-композиция для тестирования кода, принимающего
// observability.Observer (в т.ч. конструкторов SDK-модулей). Внутри —
// настоящий observability.New поверх mock-реализаций, поэтому поведение
// (обогащение полями service/environment, ctx-поля, хуки) совпадает с боевым.
//
// Записанные вызовы доступны через поля Logger, Metrics и Tracer:
//
//	obs := apitest.NewObserver()
//	mw := observabilityhttp.NewMiddleware(obs)
//	...
//	require.Len(t, obs.Logger.Entries, 1)
//	require.Len(t, obs.Tracer.Spans, 1)
type Observer struct {
	observability.Observer

	Logger  *Logger
	Metrics *Metrics
	Tracer  *Tracer
}

// NewObserver создаёт mock Observer с service="test-service", environment="test".
func NewObserver(opts ...observability.ObserverOption) *Observer {
	logger := &Logger{}
	metrics := NewMetrics()
	tracer := &Tracer{}
	return &Observer{
		Observer: observability.New("test-service", "test", logger, metrics, tracer, opts...),
		Logger:   logger,
		Metrics:  metrics,
		Tracer:   tracer,
	}
}
