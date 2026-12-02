package observability

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// --- withTracerField / withTracerFields ---

func TestWithTracerField_WrapsTracer(t *testing.T) {
	tr := &mockTracer{}

	et := withTracerField(tr, String("k", "v"))

	assert.IsType(t, &enrichedTracer{}, et)
	assert.Equal(t, tr, et.Tracer)
	require.Len(t, et.fields, 1)
	assert.Equal(t, "k", et.fields[0].Key())
}

func TestWithTracerField_FlattensNested(t *testing.T) {
	tr := &mockTracer{}

	et1 := withTracerField(tr, String("a", "1"))
	et2 := withTracerField(et1, String("b", "2"))

	assert.Equal(t, tr, et2.Tracer)
	require.Len(t, et2.fields, 2)
	assert.Equal(t, "a", et2.fields[0].Key())
	assert.Equal(t, "b", et2.fields[1].Key())
}

func TestWithTracerFields_WrapsTracer(t *testing.T) {
	tr := &mockTracer{}

	et := withTracerFields(tr, []Field{String("a", "1"), Int("b", 2)})

	assert.Equal(t, tr, et.Tracer)
	require.Len(t, et.fields, 2)
}

func TestWithTracerFields_FlattensNested(t *testing.T) {
	tr := &mockTracer{}

	et1 := withTracerFields(tr, []Field{String("a", "1")})
	et2 := withTracerFields(et1, []Field{String("b", "2"), String("c", "3")})

	assert.Equal(t, tr, et2.Tracer)
	require.Len(t, et2.fields, 3)
}

func TestWithTracerField_DoesNotMutateOriginal(t *testing.T) {
	tr := &mockTracer{}

	et1 := withTracerField(tr, String("a", "1"))
	_ = withTracerField(et1, String("b", "2"))

	require.Len(t, et1.fields, 1)
	assert.Equal(t, "a", et1.fields[0].Key())
}

// --- Start добавляет атрибуты ---

func TestEnrichedTracer_Start_AddsAttributes(t *testing.T) {
	tr := &mockTracer{}
	et := withTracerField(tr, String("env", "test"))

	_, span := et.Start(context.Background(), "op")
	span.End()

	require.Len(t, tr.spans, 1)
	assert.Equal(t, "op", tr.spans[0].name)
	assert.Equal(t, "test", tr.spans[0].attrs["env"])
}

func TestEnrichedTracer_Start_MultipleFields(t *testing.T) {
	tr := &mockTracer{}
	et := withTracerFields(tr, []Field{
		String("service", "api"),
		String("env", "prod"),
	})

	_, span := et.Start(context.Background(), "op")
	span.End()

	require.Len(t, tr.spans, 1)
	assert.Equal(t, "api", tr.spans[0].attrs["service"])
	assert.Equal(t, "prod", tr.spans[0].attrs["env"])
}

func TestEnrichedTracer_Start_ChainedFields(t *testing.T) {
	tr := &mockTracer{}

	et := withTracerField(tr, String("a", "1"))
	et = withTracerField(et, String("b", "2"))
	et = withTracerField(et, String("c", "3"))

	_, span := et.Start(context.Background(), "op")
	span.End()

	require.Len(t, tr.spans, 1)
	assert.Equal(t, "1", tr.spans[0].attrs["a"])
	assert.Equal(t, "2", tr.spans[0].attrs["b"])
	assert.Equal(t, "3", tr.spans[0].attrs["c"])
}

func TestEnrichedTracer_Start_UserAttributesMerge(t *testing.T) {
	tr := &mockTracer{}
	et := withTracerField(tr, String("enriched", "yes"))

	_, span := et.Start(context.Background(), "op")
	span.SetAttributes(String("user", "val"))
	span.End()

	require.Len(t, tr.spans, 1)
	assert.Equal(t, "yes", tr.spans[0].attrs["enriched"])
	assert.Equal(t, "val", tr.spans[0].attrs["user"])
}

func TestEnrichedTracer_Start_NoFields(t *testing.T) {
	tr := &mockTracer{}
	et := withTracerFields(tr, nil)

	_, span := et.Start(context.Background(), "op")
	span.End()

	require.Len(t, tr.spans, 1)
	assert.Empty(t, tr.spans[0].attrs)
}

// --- WithLinkFromContext ---

func TestWithLinkFromContext_AppendsContexts(t *testing.T) {
	type ctxKey struct{}
	c1 := context.WithValue(context.Background(), ctxKey{}, "a")
	c2 := context.WithValue(context.Background(), ctxKey{}, "b")

	var cfg SpanConfig
	WithLinkFromContext(c1)(&cfg)
	WithLinkFromContext(c2)(&cfg)

	require.Len(t, cfg.Links, 2)
	assert.Equal(t, c1, cfg.Links[0])
	assert.Equal(t, c2, cfg.Links[1])
}

// --- enrichedTracer реализует Tracer ---

func TestEnrichedTracer_ImplementsTracer(t *testing.T) {
	tr := &mockTracer{}
	et := withTracerField(tr, String("k", "v"))

	var _ Tracer = et
}
