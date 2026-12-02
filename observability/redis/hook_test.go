package observabilityredis

import (
	"context"
	"errors"
	"net"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/TraumTech/stapel-go/observability"
	"github.com/TraumTech/stapel-go/observability/apitest"
)

func newTestHook() (*Hook, *apitest.Logger, *apitest.Metrics, *apitest.Tracer) {
	logger := &apitest.Logger{}
	metrics := apitest.NewMetrics()
	tracer := &apitest.Tracer{}
	obs := observability.New("test", "test", logger, metrics, tracer)
	return NewHook(obs), logger, metrics, tracer
}

func TestProcessHook_Success(t *testing.T) {
	hook, logger, metrics, tracer := newTestHook()

	next := func(ctx context.Context, cmd redis.Cmder) error { return nil }
	process := hook.ProcessHook(next)

	ctx := context.Background()
	cmd := redis.NewCmd(ctx, "GET", "key")
	err := process(ctx, cmd)

	require.NoError(t, err)

	// Logger: Debug
	require.Len(t, logger.Entries, 1)
	assert.Equal(t, "debug", logger.Entries[0].Level)
	assert.Equal(t, "redis command completed", logger.Entries[0].Msg)

	// Tracer: span OK
	require.Len(t, tracer.Spans, 1)
	span := tracer.Spans[0]
	assert.Equal(t, observability.SpanKindClient, span.Kind)
	assert.Equal(t, "redis", span.Attributes["db.system"])
	assert.Equal(t, observability.SpanStatusOK, span.Status)
	assert.Empty(t, span.Errors)
	assert.True(t, span.Ended)

	// Metrics: status=ok
	counter := metrics.Counters["redis_commands_total"]
	require.NotNil(t, counter)
	require.Len(t, counter.Calls, 1)
	assertAttr(t, counter.Calls[0].Attrs, "status", "ok")

	histogram := metrics.Histograms["redis_command_duration_seconds"]
	require.NotNil(t, histogram)
	require.Len(t, histogram.Calls, 1)
}

func TestProcessHook_Error(t *testing.T) {
	hook, logger, metrics, tracer := newTestHook()

	cmdErr := errors.New("connection refused")
	next := func(ctx context.Context, cmd redis.Cmder) error { return cmdErr }
	process := hook.ProcessHook(next)

	ctx := context.Background()
	cmd := redis.NewCmd(ctx, "SET", "key", "val")
	err := process(ctx, cmd)

	require.ErrorIs(t, err, cmdErr)

	// Logger: Error
	require.Len(t, logger.Entries, 1)
	assert.Equal(t, "error", logger.Entries[0].Level)
	assert.Equal(t, "redis command failed", logger.Entries[0].Msg)

	// Tracer: span Error
	span := tracer.Spans[0]
	assert.Equal(t, observability.SpanStatusError, span.Status)
	require.Len(t, span.Errors, 1)
	assert.ErrorIs(t, span.Errors[0], cmdErr)
	assert.True(t, span.Ended)

	// Metrics: status=error
	assertAttr(t, metrics.Counters["redis_commands_total"].Calls[0].Attrs, "status", "error")
}

func TestProcessHook_RedisNil(t *testing.T) {
	hook, logger, metrics, tracer := newTestHook()

	next := func(ctx context.Context, cmd redis.Cmder) error { return redis.Nil }
	process := hook.ProcessHook(next)

	ctx := context.Background()
	cmd := redis.NewCmd(ctx, "GET", "missing-key")
	err := process(ctx, cmd)

	require.ErrorIs(t, err, redis.Nil)

	// redis.Nil — не ошибка: Debug, span OK, status=ok
	assert.Equal(t, "debug", logger.Entries[0].Level)
	assert.Equal(t, observability.SpanStatusOK, tracer.Spans[0].Status)
	assert.Empty(t, tracer.Spans[0].Errors)
	assertAttr(t, metrics.Counters["redis_commands_total"].Calls[0].Attrs, "status", "ok")
}

func TestProcessPipelineHook_Success(t *testing.T) {
	hook, logger, _, tracer := newTestHook()

	next := func(ctx context.Context, cmds []redis.Cmder) error { return nil }
	process := hook.ProcessPipelineHook(next)

	ctx := context.Background()
	cmds := []redis.Cmder{redis.NewCmd(ctx, "GET", "a"), redis.NewCmd(ctx, "GET", "b")}
	err := process(ctx, cmds)

	require.NoError(t, err)

	// Один span pipeline
	require.Len(t, tracer.Spans, 1)
	assert.Equal(t, "redis pipeline", tracer.Spans[0].Name)
	assert.Equal(t, "pipeline", tracer.Spans[0].Attributes["db.operation"])

	// Один лог pipeline
	require.Len(t, logger.Entries, 1)
	assert.Equal(t, "debug", logger.Entries[0].Level)
}

func TestDialHook_Success(t *testing.T) {
	hook, logger, metrics, tracer := newTestHook()

	called := false
	conn := &net.TCPConn{}
	var next redis.DialHook = func(ctx context.Context, network, addr string) (net.Conn, error) {
		called = true
		return conn, nil
	}

	dial := hook.DialHook(next)
	got, err := dial(context.Background(), "tcp", "localhost:6379")

	require.NoError(t, err)
	assert.True(t, called, "next dial hook was not called")
	assert.Equal(t, conn, got, "dialed connection must be passed through unchanged")

	// Logger
	require.Len(t, logger.Entries, 1)
	assert.Equal(t, "debug", logger.Entries[0].Level)
	assert.Equal(t, "redis dial completed", logger.Entries[0].Msg)

	// Tracer
	require.Len(t, tracer.Spans, 1)
	span := tracer.Spans[0]
	assert.Equal(t, "redis dial", span.Name)
	assert.Equal(t, observability.SpanKindClient, span.Kind)
	assert.Equal(t, "dial", span.Attributes["db.operation"])
	assert.Equal(t, "tcp", span.Attributes["network.transport"])
	assert.Equal(t, observability.SpanStatusOK, span.Status)
	assert.True(t, span.Ended)

	// Metrics: status=ok, network=tcp
	counter := metrics.Counters["redis_dials_total"]
	require.NotNil(t, counter)
	require.Len(t, counter.Calls, 1)
	assertAttr(t, counter.Calls[0].Attrs, "status", "ok")
	assertAttr(t, counter.Calls[0].Attrs, "network", "tcp")

	histogram := metrics.Histograms["redis_dial_duration_seconds"]
	require.NotNil(t, histogram)
	require.Len(t, histogram.Calls, 1)
}

func TestDialHook_Error(t *testing.T) {
	hook, logger, metrics, tracer := newTestHook()

	dialErr := errors.New("i/o timeout")
	var next redis.DialHook = func(ctx context.Context, network, addr string) (net.Conn, error) {
		return nil, dialErr
	}

	dial := hook.DialHook(next)
	_, err := dial(context.Background(), "tcp", "localhost:6379")

	require.ErrorIs(t, err, dialErr)

	// Logger: Error
	require.Len(t, logger.Entries, 1)
	assert.Equal(t, "error", logger.Entries[0].Level)
	assert.Equal(t, "redis dial failed", logger.Entries[0].Msg)

	// Tracer: span Error
	span := tracer.Spans[0]
	assert.Equal(t, observability.SpanStatusError, span.Status)
	require.Len(t, span.Errors, 1)
	assert.ErrorIs(t, span.Errors[0], dialErr)
	assert.True(t, span.Ended)

	// Metrics: status=error
	assertAttr(t, metrics.Counters["redis_dials_total"].Calls[0].Attrs, "status", "error")
}

func assertAttr(t *testing.T, attrs []observability.KeyValue, key, want string) {
	t.Helper()
	for _, a := range attrs {
		if a.Key == key {
			assert.Equal(t, want, a.Value, "attr %s", key)
			return
		}
	}
	t.Errorf("attr %s not found in %v", key, attrs)
}
