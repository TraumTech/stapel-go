package observabilityotel

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/TraumTech/stapel-go/observability"
)

// Tracer адаптирует OpenTelemetry к интерфейсу api.Tracer.
type Tracer struct {
	tracer trace.Tracer
}

// New оборачивает существующий OpenTelemetry Tracer.
func New(tracer trace.Tracer) *Tracer {
	return &Tracer{tracer: tracer}
}

func (t *Tracer) Start(ctx context.Context, name string, opts ...observability.SpanOption) (context.Context, observability.Span) {
	var cfg observability.SpanConfig
	for _, opt := range opts {
		opt(&cfg)
	}

	startOpts := []trace.SpanStartOption{trace.WithSpanKind(toOTELSpanKind(cfg.Kind))}
	if links := toOTELLinks(cfg.Links); len(links) > 0 {
		startOpts = append(startOpts, trace.WithLinks(links...))
	}

	ctx, otelSpan := t.tracer.Start(ctx, name, startOpts...)
	return ctx, &span{span: otelSpan}
}

// toOTELLinks строит links из переданных контекстов, беря только те, где есть
// валидный span-контекст (например, после Propagator.Extract из заголовков).
func toOTELLinks(ctxs []context.Context) []trace.Link {
	links := make([]trace.Link, 0, len(ctxs))
	for _, lctx := range ctxs {
		if trace.SpanContextFromContext(lctx).IsValid() {
			links = append(links, trace.LinkFromContext(lctx))
		}
	}
	return links
}

type span struct {
	span trace.Span
}

func (s *span) End() {
	s.span.End()
}

func (s *span) SetName(name string) {
	s.span.SetName(name)
}

func (s *span) SetAttributes(attrs ...observability.Field) {
	for _, f := range attrs {
		s.span.SetAttributes(toOTELAttribute(f.Key(), f.Value()))
	}
}

func (s *span) RecordError(err error) {
	s.span.RecordError(err)
}

func (s *span) SetStatus(code observability.SpanStatusCode, description string) {
	s.span.SetStatus(toOTELStatusCode(code), description)
}

func toOTELSpanKind(kind observability.SpanKind) trace.SpanKind {
	switch kind {
	case observability.SpanKindServer:
		return trace.SpanKindServer
	case observability.SpanKindClient:
		return trace.SpanKindClient
	case observability.SpanKindProducer:
		return trace.SpanKindProducer
	case observability.SpanKindConsumer:
		return trace.SpanKindConsumer
	default:
		return trace.SpanKindInternal
	}
}

func toOTELStatusCode(code observability.SpanStatusCode) codes.Code {
	switch code {
	case observability.SpanStatusOK:
		return codes.Ok
	case observability.SpanStatusError:
		return codes.Error
	default:
		return codes.Unset
	}
}

func toOTELAttribute(key string, value any) attribute.KeyValue {
	switch v := value.(type) {
	case string:
		return attribute.String(key, v)
	case int:
		return attribute.Int(key, v)
	case int64:
		return attribute.Int64(key, v)
	case float64:
		return attribute.Float64(key, v)
	case bool:
		return attribute.Bool(key, v)
	default:
		return attribute.String(key, fmt.Sprint(v))
	}
}
