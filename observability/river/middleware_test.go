package observabilityriver

import (
	"context"
	"errors"
	"testing"

	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/TraumTech/stapel-go/observability"
	"github.com/TraumTech/stapel-go/observability/apitest"
)

func newTestMiddleware(t *testing.T, opts ...Option) (*insertMiddleware, *workerMiddleware, *apitest.Observer) {
	t.Helper()
	obs := apitest.NewObserver()
	mws := NewMiddleware(obs.Observer, opts...)

	var (
		im *insertMiddleware
		wm *workerMiddleware
	)
	for _, mw := range mws {
		switch m := mw.(type) {
		case *insertMiddleware:
			im = m
		case *workerMiddleware:
			wm = m
		}
	}
	require.NotNil(t, im, "insert middleware not returned")
	require.NotNil(t, wm, "worker middleware not returned")
	return im, wm, obs
}

func TestNewMiddlewareReturnsBoth(t *testing.T) {
	obs := apitest.NewObserver()
	mws := NewMiddleware(obs.Observer)
	require.Len(t, mws, 2)
	_, okInsert := mws[0].(rivertype.JobInsertMiddleware)
	_, okWorker := mws[1].(rivertype.WorkerMiddleware)
	assert.True(t, okInsert, "first middleware must implement JobInsertMiddleware")
	assert.True(t, okWorker, "second middleware must implement WorkerMiddleware")
}

func TestWorkSuccess(t *testing.T) {
	_, wm, obs := newTestMiddleware(t)
	job := &rivertype.JobRow{ID: 7, Kind: "send_email", Queue: "default", Attempt: 1, MaxAttempts: 3}

	called := false
	err := wm.Work(context.Background(), job, func(context.Context) error {
		called = true
		return nil
	})

	require.NoError(t, err)
	assert.True(t, called)

	require.Len(t, obs.Tracer.Spans, 1)
	span := obs.Tracer.Spans[0]
	assert.Equal(t, "river work send_email", span.Name)
	assert.Equal(t, observability.SpanKindConsumer, span.Kind)
	assert.Equal(t, observability.SpanStatusOK, span.Status)
	assert.True(t, span.Ended)
	assert.Equal(t, "send_email", span.Attributes["river.kind"])
	assert.Equal(t, int64(7), span.Attributes["river.job_id"])

	jobs := obs.Metrics.Counters["river_work_jobs_total"]
	require.NotNil(t, jobs)
	require.Len(t, jobs.Calls, 1)
	assert.Contains(t, jobs.Calls[0].Attrs, observability.KeyValue{Key: "kind", Value: "send_email"})
	assert.Contains(t, jobs.Calls[0].Attrs, observability.KeyValue{Key: "queue", Value: "default"})
	assert.Contains(t, jobs.Calls[0].Attrs, observability.KeyValue{Key: "status", Value: "ok"})

	require.NotNil(t, obs.Metrics.Histograms["river_work_duration_seconds"])
	assert.Equal(t, 1, obs.Metrics.Histograms["river_work_duration_seconds"].CallCount())

	require.Len(t, obs.Logger.Entries, 1)
	assert.Equal(t, "debug", obs.Logger.Entries[0].Level)
	assert.Equal(t, "river work completed", obs.Logger.Entries[0].Msg)
}

func TestWorkError(t *testing.T) {
	_, wm, obs := newTestMiddleware(t)
	job := &rivertype.JobRow{ID: 1, Kind: "resize", Queue: "media"}
	boom := errors.New("boom")

	err := wm.Work(context.Background(), job, func(context.Context) error { return boom })

	require.ErrorIs(t, err, boom)

	span := obs.Tracer.Spans[0]
	assert.Equal(t, observability.SpanStatusError, span.Status)
	require.Len(t, span.Errors, 1)

	jobs := obs.Metrics.Counters["river_work_jobs_total"]
	require.Len(t, jobs.Calls, 1)
	assert.Contains(t, jobs.Calls[0].Attrs, observability.KeyValue{Key: "kind", Value: "resize"})
	assert.Contains(t, jobs.Calls[0].Attrs, observability.KeyValue{Key: "queue", Value: "media"})
	assert.Contains(t, jobs.Calls[0].Attrs, observability.KeyValue{Key: "status", Value: "error"})

	// Штатная ошибка — не паника: счётчик паник не инкрементируется.
	if panics := obs.Metrics.Counters[observability.ControllerPanicsMetric]; panics != nil {
		assert.Zero(t, panics.CallCount())
	}

	require.Len(t, obs.Logger.Entries, 1)
	assert.Equal(t, "error", obs.Logger.Entries[0].Level)
	assert.Equal(t, "river work failed", obs.Logger.Entries[0].Msg)
}

func TestWorkPanicRecovered(t *testing.T) {
	_, wm, obs := newTestMiddleware(t)
	job := &rivertype.JobRow{ID: 2, Kind: "explode", Queue: "default"}

	err := wm.Work(context.Background(), job, func(context.Context) error {
		panic("kaboom")
	})

	require.Error(t, err)
	assert.True(t, isPanic(err))

	// Паника учтена и как ошибка обработки, и в отдельном счётчике паник.
	jobs := obs.Metrics.Counters["river_work_jobs_total"]
	require.Len(t, jobs.Calls, 1)
	assert.Contains(t, jobs.Calls[0].Attrs, observability.KeyValue{Key: "status", Value: "error"})

	panics := obs.Metrics.Counters[observability.ControllerPanicsMetric]
	require.NotNil(t, panics)
	require.Len(t, panics.Calls, 1)
	assert.Contains(t, panics.Calls[0].Attrs, observability.KeyValue{Key: observability.LabelController, Value: "river"})
	assert.Contains(t, panics.Calls[0].Attrs, observability.KeyValue{Key: observability.LabelMethod, Value: "explode"})
}

func TestWorkPanicWithErrorUnwraps(t *testing.T) {
	_, wm, _ := newTestMiddleware(t)
	job := &rivertype.JobRow{Kind: "k", Queue: "q"}
	sentinel := errors.New("sentinel")

	err := wm.Work(context.Background(), job, func(context.Context) error {
		panic(sentinel)
	})

	require.ErrorIs(t, err, sentinel)
}

func TestInsertManySingleKind(t *testing.T) {
	im, _, obs := newTestMiddleware(t)
	params := []*rivertype.JobInsertParams{
		{Kind: "send_email", Queue: "default"},
		{Kind: "send_email", Queue: "default"},
	}

	called := false
	res, err := im.InsertMany(context.Background(), params, func(context.Context) ([]*rivertype.JobInsertResult, error) {
		called = true
		return nil, nil
	})

	require.NoError(t, err)
	assert.Nil(t, res)
	assert.True(t, called)

	require.Len(t, obs.Tracer.Spans, 1)
	span := obs.Tracer.Spans[0]
	assert.Equal(t, "river insert send_email", span.Name)
	assert.Equal(t, observability.SpanKindProducer, span.Kind)
	assert.Equal(t, observability.SpanStatusOK, span.Status)

	jobs := obs.Metrics.Counters["river_insert_jobs_total"]
	require.NotNil(t, jobs)
	require.Len(t, jobs.Calls, 1)
	assert.Equal(t, float64(2), jobs.Calls[0].Value)
	assert.Contains(t, jobs.Calls[0].Attrs, observability.KeyValue{Key: "kind", Value: "send_email"})
	assert.Contains(t, jobs.Calls[0].Attrs, observability.KeyValue{Key: "queue", Value: "default"})
	assert.Contains(t, jobs.Calls[0].Attrs, observability.KeyValue{Key: "status", Value: "ok"})

	assert.Equal(t, 1, obs.Metrics.Histograms["river_insert_duration_seconds"].CallCount())

	require.Len(t, obs.Logger.Entries, 1)
	assert.Equal(t, "river insert completed", obs.Logger.Entries[0].Msg)
}

func TestInsertManyMixedKinds(t *testing.T) {
	im, _, obs := newTestMiddleware(t)
	params := []*rivertype.JobInsertParams{
		{Kind: "a", Queue: "default"},
		{Kind: "b", Queue: "default"},
	}

	_, err := im.InsertMany(context.Background(), params, func(context.Context) ([]*rivertype.JobInsertResult, error) {
		return nil, nil
	})
	require.NoError(t, err)

	// Разнотипный батч — общий kind в имени спана не выставляется.
	assert.Equal(t, "river insert", obs.Tracer.Spans[0].Name)

	jobs := obs.Metrics.Counters["river_insert_jobs_total"]
	require.Len(t, jobs.Calls, 2)
}

func TestInsertManyError(t *testing.T) {
	im, _, obs := newTestMiddleware(t)
	params := []*rivertype.JobInsertParams{{Kind: "k", Queue: "q"}}
	boom := errors.New("insert failed")

	_, err := im.InsertMany(context.Background(), params, func(context.Context) ([]*rivertype.JobInsertResult, error) {
		return nil, boom
	})

	require.ErrorIs(t, err, boom)
	assert.Equal(t, observability.SpanStatusError, obs.Tracer.Spans[0].Status)
	assert.Equal(t, "error", obs.Logger.Entries[0].Level)

	jobs := obs.Metrics.Counters["river_insert_jobs_total"]
	require.Len(t, jobs.Calls, 1)
	assert.Contains(t, jobs.Calls[0].Attrs, observability.KeyValue{Key: "status", Value: "error"})
}

func TestInsertInjectsTraceIntoMetadata(t *testing.T) {
	usePropagator(t, fakePropagator{})
	im, _, _ := newTestMiddleware(t)

	params := []*rivertype.JobInsertParams{{Kind: "k", Queue: "q"}}
	ctx := context.WithValue(context.Background(), traceCtxKey{}, "trace-abc")

	_, err := im.InsertMany(ctx, params, func(context.Context) ([]*rivertype.JobInsertResult, error) {
		return nil, nil
	})
	require.NoError(t, err)

	require.NotEmpty(t, params[0].Metadata)
	assert.Contains(t, string(params[0].Metadata), traceMetadataKey)
}

func TestInsertThenWorkPropagatesTrace(t *testing.T) {
	usePropagator(t, fakePropagator{})
	im, wm, _ := newTestMiddleware(t)

	params := []*rivertype.JobInsertParams{{Kind: "k", Queue: "q"}}
	insertCtx := context.WithValue(context.Background(), traceCtxKey{}, "trace-end-to-end")
	_, err := im.InsertMany(insertCtx, params, func(context.Context) ([]*rivertype.JobInsertResult, error) {
		return nil, nil
	})
	require.NoError(t, err)

	// Воркер получает метаданные задачи и должен восстановить trace-контекст.
	job := &rivertype.JobRow{Kind: "k", Queue: "q", Metadata: params[0].Metadata}
	var workCtx context.Context
	err = wm.Work(context.Background(), job, func(ctx context.Context) error {
		workCtx = ctx
		return nil
	})
	require.NoError(t, err)
	assert.Equal(t, "trace-end-to-end", workCtx.Value(traceCtxKey{}))
}
