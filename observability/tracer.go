package observability

import "context"

// Tracer создаёт спаны для распределённой трассировки.
type Tracer interface {
	Start(ctx context.Context, name string, opts ...SpanOption) (context.Context, Span)
}

// SpanOption конфигурирует спан.
type SpanOption func(*SpanConfig)

// SpanConfig содержит конфигурацию спана.
type SpanConfig struct {
	Kind  SpanKind
	Links []context.Context
}

// SpanKind описывает отношение спана к его родителю.
type SpanKind int

const (
	SpanKindInternal SpanKind = iota
	SpanKindServer
	SpanKindClient
	SpanKindProducer
	SpanKindConsumer
)

func WithSpanKind(kind SpanKind) SpanOption {
	return func(c *SpanConfig) {
		c.Kind = kind
	}
}

// WithLinkFromContext добавляет к создаваемому спану link на спан, чей контекст
// лежит в linked. Типичный источник — результат Propagator.Extract из заголовков
// сообщения: так батч-спан consumer'а связывается с producer-спанами сообщений
// пачки, не становясь их потомком (у спана ровно один родитель, но сколько
// угодно links).
//
// Бэкенды без поддержки links (или контекст без валидного span-контекста) вызов
// игнорируют. Контекст используется только в момент Start.
func WithLinkFromContext(linked context.Context) SpanOption {
	return func(c *SpanConfig) {
		c.Links = append(c.Links, linked)
	}
}

// enrichedTracer оборачивает Tracer и добавляет атрибуты к каждому спану.
type enrichedTracer struct {
	Tracer
	fields []Field
}

func (t *enrichedTracer) Start(ctx context.Context, name string, opts ...SpanOption) (context.Context, Span) {
	ctx, span := t.Tracer.Start(ctx, name, opts...)
	span.SetAttributes(t.fields...)
	return ctx, span
}

func withTracerField(t Tracer, f Field) *enrichedTracer {
	if et, ok := t.(*enrichedTracer); ok {
		fields := make([]Field, len(et.fields), len(et.fields)+1)
		copy(fields, et.fields)
		return &enrichedTracer{Tracer: et.Tracer, fields: append(fields, f)}
	}
	return &enrichedTracer{Tracer: t, fields: []Field{f}}
}

func withTracerFields(t Tracer, extra []Field) *enrichedTracer {
	if et, ok := t.(*enrichedTracer); ok {
		fields := make([]Field, len(et.fields), len(et.fields)+len(extra))
		copy(fields, et.fields)
		return &enrichedTracer{Tracer: et.Tracer, fields: append(fields, extra...)}
	}
	return &enrichedTracer{Tracer: t, fields: extra}
}

// Span представляет единицу работы в трассировке.
type Span interface {
	End()
	SetName(name string)
	SetAttributes(attrs ...Field)
	RecordError(err error)
	SetStatus(code SpanStatusCode, description string)
}

// SpanStatusCode представляет статус спана.
type SpanStatusCode int

const (
	SpanStatusUnset SpanStatusCode = iota
	SpanStatusOK
	SpanStatusError
)
