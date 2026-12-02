package observabilityotel

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/TraumTech/stapel-go/observability"
)

func newTestTracer() (*Tracer, *tracetest.SpanRecorder) {
	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	otelTracer := tp.Tracer("test")
	return New(otelTracer), recorder
}

// --- Start ---

func TestTracer_Start(t *testing.T) {
	tr, recorder := newTestTracer()

	ctx, span := tr.Start(context.Background(), "test-span")
	span.End()

	require.NotNil(t, ctx)
	require.NotNil(t, span)

	spans := recorder.Ended()
	require.Len(t, spans, 1)
	assert.Equal(t, "test-span", spans[0].Name())
	assert.Equal(t, trace.SpanKindInternal, spans[0].SpanKind())
}

func TestTracer_Start_ContextHasSpan(t *testing.T) {
	tr, _ := newTestTracer()

	ctx, span := tr.Start(context.Background(), "parent")
	_, child := tr.Start(ctx, "child")
	child.End()
	span.End()

	// child span should have parent's trace context
	parentSpan := trace.SpanFromContext(ctx)
	assert.True(t, parentSpan.SpanContext().IsValid())
}

// --- Links ---

func TestTracer_Start_LinkFromContext(t *testing.T) {
	tr, recorder := newTestTracer()

	// Producer-спан, чей контекст станет источником link.
	prodCtx, prod := tr.Start(context.Background(), "producer")
	prodSC := trace.SpanFromContext(prodCtx).SpanContext()
	prod.End()

	// Батч-спан с link на producer-спан (в своём, отдельном трейсе).
	_, batch := tr.Start(context.Background(), "batch",
		observability.WithSpanKind(observability.SpanKindConsumer),
		observability.WithLinkFromContext(prodCtx),
	)
	batch.End()

	var batchSpan sdktrace.ReadOnlySpan
	for _, s := range recorder.Ended() {
		if s.Name() == "batch" {
			batchSpan = s
		}
	}
	require.NotNil(t, batchSpan)

	links := batchSpan.Links()
	require.Len(t, links, 1)
	assert.Equal(t, prodSC.TraceID(), links[0].SpanContext.TraceID())
	assert.Equal(t, prodSC.SpanID(), links[0].SpanContext.SpanID())
	// Линк — в другом трейсе, а не родитель: trace_id батча отличается.
	assert.NotEqual(t, prodSC.TraceID(), batchSpan.SpanContext().TraceID())
}

func TestTracer_Start_LinkFromContext_SkipsInvalid(t *testing.T) {
	tr, recorder := newTestTracer()

	// Контекст без спана → невалидный span-контекст → link не создаётся.
	_, span := tr.Start(context.Background(), "batch",
		observability.WithLinkFromContext(context.Background()))
	span.End()

	spans := recorder.Ended()
	require.Len(t, spans, 1)
	assert.Empty(t, spans[0].Links())
}

// --- SpanKind mapping ---

func TestTracer_Start_SpanKinds(t *testing.T) {
	tests := []struct {
		name string
		kind observability.SpanKind
		want trace.SpanKind
	}{
		{"internal", observability.SpanKindInternal, trace.SpanKindInternal},
		{"server", observability.SpanKindServer, trace.SpanKindServer},
		{"client", observability.SpanKindClient, trace.SpanKindClient},
		{"producer", observability.SpanKindProducer, trace.SpanKindProducer},
		{"consumer", observability.SpanKindConsumer, trace.SpanKindConsumer},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tr, recorder := newTestTracer()

			_, span := tr.Start(context.Background(), "span", observability.WithSpanKind(tt.kind))
			span.End()

			spans := recorder.Ended()
			require.Len(t, spans, 1)
			assert.Equal(t, tt.want, spans[0].SpanKind())
		})
	}
}

// --- SetAttributes ---

func TestSpan_SetAttributes(t *testing.T) {
	tr, recorder := newTestTracer()

	_, span := tr.Start(context.Background(), "span")
	span.SetAttributes(
		observability.String("key.string", "value"),
		observability.Int("key.int", 42),
		observability.Int64("key.int64", 123456789),
		observability.Float64("key.float64", 3.14),
		observability.Bool("key.bool", true),
	)
	span.End()

	spans := recorder.Ended()
	require.Len(t, spans, 1)

	attrs := attrMap(spans[0].Attributes())
	assert.Equal(t, "value", attrs["key.string"].AsString())
	assert.Equal(t, int64(42), attrs["key.int"].AsInt64())
	assert.Equal(t, int64(123456789), attrs["key.int64"].AsInt64())
	assert.InDelta(t, 3.14, attrs["key.float64"].AsFloat64(), 0.001)
	assert.True(t, attrs["key.bool"].AsBool())
}

func TestSpan_SetAttributes_Duration(t *testing.T) {
	tr, recorder := newTestTracer()

	_, span := tr.Start(context.Background(), "span")
	span.SetAttributes(observability.Duration("dur", 500*time.Millisecond))
	span.End()

	spans := recorder.Ended()
	require.Len(t, spans, 1)

	attrs := attrMap(spans[0].Attributes())
	// Duration falls into default case: fmt.Sprint
	assert.Equal(t, "500ms", attrs["dur"].AsString())
}

func TestSpan_SetAttributes_Error(t *testing.T) {
	tr, recorder := newTestTracer()

	_, span := tr.Start(context.Background(), "span")
	span.SetAttributes(observability.Err(errors.New("test error")))
	span.End()

	spans := recorder.Ended()
	require.Len(t, spans, 1)

	attrs := attrMap(spans[0].Attributes())
	assert.Equal(t, "test error", attrs["error"].AsString())
}

// --- RecordError ---

func TestSpan_RecordError(t *testing.T) {
	tr, recorder := newTestTracer()
	testErr := errors.New("something failed")

	_, span := tr.Start(context.Background(), "span")
	span.RecordError(testErr)
	span.End()

	spans := recorder.Ended()
	require.Len(t, spans, 1)

	events := spans[0].Events()
	require.NotEmpty(t, events)
	assert.Equal(t, "exception", events[0].Name)

	eventAttrs := attrMap(events[0].Attributes)
	assert.Equal(t, "something failed", eventAttrs["exception.message"].AsString())
}

// --- SetStatus ---

func TestSpan_SetStatus_OK(t *testing.T) {
	tr, recorder := newTestTracer()

	_, span := tr.Start(context.Background(), "span")
	span.SetStatus(observability.SpanStatusOK, "")
	span.End()

	spans := recorder.Ended()
	require.Len(t, spans, 1)
	assert.Equal(t, codes.Ok, spans[0].Status().Code)
}

func TestSpan_SetStatus_Error(t *testing.T) {
	tr, recorder := newTestTracer()

	_, span := tr.Start(context.Background(), "span")
	span.SetStatus(observability.SpanStatusError, "error description")
	span.End()

	spans := recorder.Ended()
	require.Len(t, spans, 1)
	assert.Equal(t, codes.Error, spans[0].Status().Code)
	assert.Equal(t, "error description", spans[0].Status().Description)
}

func TestSpan_SetStatus_Unset(t *testing.T) {
	tr, recorder := newTestTracer()

	_, span := tr.Start(context.Background(), "span")
	span.SetStatus(observability.SpanStatusUnset, "")
	span.End()

	spans := recorder.Ended()
	require.Len(t, spans, 1)
	assert.Equal(t, codes.Unset, spans[0].Status().Code)
}

// --- End ---

func TestSpan_End(t *testing.T) {
	tr, recorder := newTestTracer()

	_, span := tr.Start(context.Background(), "span")

	// Before End — no finished spans
	assert.Empty(t, recorder.Ended())

	span.End()
	assert.Len(t, recorder.Ended(), 1)
}

// --- toOTELAttribute ---

func TestToOTELAttribute_AllTypes(t *testing.T) {
	tests := []struct {
		name  string
		value any
		check func(t *testing.T, kv attribute.KeyValue)
	}{
		{
			"string",
			"hello",
			func(t *testing.T, kv attribute.KeyValue) {
				assert.Equal(t, attribute.STRING, kv.Value.Type())
				assert.Equal(t, "hello", kv.Value.AsString())
			},
		},
		{
			"int",
			42,
			func(t *testing.T, kv attribute.KeyValue) {
				assert.Equal(t, attribute.INT64, kv.Value.Type())
				assert.Equal(t, int64(42), kv.Value.AsInt64())
			},
		},
		{
			"int64",
			int64(999),
			func(t *testing.T, kv attribute.KeyValue) {
				assert.Equal(t, attribute.INT64, kv.Value.Type())
				assert.Equal(t, int64(999), kv.Value.AsInt64())
			},
		},
		{
			"float64",
			3.14,
			func(t *testing.T, kv attribute.KeyValue) {
				assert.Equal(t, attribute.FLOAT64, kv.Value.Type())
				assert.InDelta(t, 3.14, kv.Value.AsFloat64(), 0.001)
			},
		},
		{
			"bool",
			true,
			func(t *testing.T, kv attribute.KeyValue) {
				assert.Equal(t, attribute.BOOL, kv.Value.Type())
				assert.True(t, kv.Value.AsBool())
			},
		},
		{
			"fallback (duration)",
			500 * time.Millisecond,
			func(t *testing.T, kv attribute.KeyValue) {
				assert.Equal(t, attribute.STRING, kv.Value.Type())
				assert.Equal(t, "500ms", kv.Value.AsString())
			},
		},
		{
			"fallback (struct)",
			struct{ X int }{X: 1},
			func(t *testing.T, kv attribute.KeyValue) {
				assert.Equal(t, attribute.STRING, kv.Value.Type())
				assert.Equal(t, "{1}", kv.Value.AsString())
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			kv := toOTELAttribute("key", tt.value)
			assert.Equal(t, attribute.Key("key"), kv.Key)
			tt.check(t, kv)
		})
	}
}

// --- toOTELStatusCode ---

func TestToOTELStatusCode(t *testing.T) {
	assert.Equal(t, codes.Ok, toOTELStatusCode(observability.SpanStatusOK))
	assert.Equal(t, codes.Error, toOTELStatusCode(observability.SpanStatusError))
	assert.Equal(t, codes.Unset, toOTELStatusCode(observability.SpanStatusUnset))
	assert.Equal(t, codes.Unset, toOTELStatusCode(observability.SpanStatusCode(99)))
}

// --- helpers ---

func attrMap(attrs []attribute.KeyValue) map[string]attribute.Value {
	m := make(map[string]attribute.Value, len(attrs))
	for _, a := range attrs {
		m[string(a.Key)] = a.Value
	}
	return m
}
