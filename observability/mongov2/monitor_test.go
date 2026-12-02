package observabilitymongov2

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"

	"github.com/TraumTech/stapel-go/observability"
	"github.com/TraumTech/stapel-go/observability/apitest"
)

func newTestMonitor() (*event.CommandMonitor, *apitest.Logger, *apitest.Metrics, *apitest.Tracer) {
	logger := &apitest.Logger{}
	metrics := apitest.NewMetrics()
	tracer := &apitest.Tracer{}
	obs := observability.New("test", "test", logger, metrics, tracer)
	return NewMonitor(obs), logger, metrics, tracer
}

func TestSucceeded(t *testing.T) {
	monitor, logger, metrics, tracer := newTestMonitor()
	ctx := context.Background()

	monitor.Started(ctx, &event.CommandStartedEvent{
		CommandName:  "find",
		DatabaseName: "testdb",
		RequestID:    1,
	})

	monitor.Succeeded(ctx, &event.CommandSucceededEvent{
		CommandFinishedEvent: event.CommandFinishedEvent{
			CommandName:  "find",
			DatabaseName: "testdb",
			RequestID:    1,
			Duration:     50 * time.Millisecond,
		},
	})

	// Logger: Debug (started) + Info (succeeded)
	require.Len(t, logger.Entries, 2)
	assert.Equal(t, "debug", logger.Entries[0].Level)
	assert.Equal(t, "mongodb command started", logger.Entries[0].Msg)
	assert.Equal(t, "debug", logger.Entries[1].Level)
	assert.Equal(t, "mongodb command succeeded", logger.Entries[1].Msg)

	// Tracer: span OK
	require.Len(t, tracer.Spans, 1)
	span := tracer.Spans[0]
	assert.Equal(t, "mongodb find", span.Name) // no Command → no collection
	assert.Equal(t, observability.SpanKindClient, span.Kind)
	assert.Equal(t, "mongodb", span.Attributes["db.system"])
	assert.Equal(t, "testdb", span.Attributes["db.name"])
	assert.Equal(t, "find", span.Attributes["db.operation"])
	assert.Equal(t, observability.SpanStatusOK, span.Status)
	assert.Empty(t, span.Errors)
	assert.True(t, span.Ended)

	// Metrics: status=ok
	counter := metrics.Counters["mongodb_commands_total"]
	require.NotNil(t, counter)
	require.Len(t, counter.Calls, 1)
	assertAttr(t, counter.Calls[0].Attrs, "command", "find")
	assertAttr(t, counter.Calls[0].Attrs, "database", "testdb")
	assertAttr(t, counter.Calls[0].Attrs, "status", "ok")

	histogram := metrics.Histograms["mongodb_command_duration_seconds"]
	require.NotNil(t, histogram)
	require.Len(t, histogram.Calls, 1)
	assert.Equal(t, (50 * time.Millisecond).Seconds(), histogram.Calls[0].Value)
}

func TestFailed(t *testing.T) {
	monitor, logger, metrics, tracer := newTestMonitor()
	ctx := context.Background()

	cmdErr := errors.New("connection refused")

	monitor.Started(ctx, &event.CommandStartedEvent{
		CommandName:  "insert",
		DatabaseName: "testdb",
		RequestID:    2,
	})

	monitor.Failed(ctx, &event.CommandFailedEvent{
		CommandFinishedEvent: event.CommandFinishedEvent{
			CommandName:  "insert",
			DatabaseName: "testdb",
			RequestID:    2,
			Duration:     100 * time.Millisecond,
		},
		Failure: cmdErr,
	})

	// Logger: Debug (started) + Error (failed)
	require.Len(t, logger.Entries, 2)
	assert.Equal(t, "debug", logger.Entries[0].Level)
	assert.Equal(t, "error", logger.Entries[1].Level)
	assert.Equal(t, "mongodb command failed", logger.Entries[1].Msg)

	// Tracer: span Error
	require.Len(t, tracer.Spans, 1)
	span := tracer.Spans[0]
	assert.Equal(t, observability.SpanStatusError, span.Status)
	require.Len(t, span.Errors, 1)
	assert.ErrorIs(t, span.Errors[0], cmdErr)
	assert.True(t, span.Ended)

	// Metrics: status=error
	assertAttr(t, metrics.Counters["mongodb_commands_total"].Calls[0].Attrs, "status", "error")

	histogram := metrics.Histograms["mongodb_command_duration_seconds"]
	require.NotNil(t, histogram)
	assert.Equal(t, (100 * time.Millisecond).Seconds(), histogram.Calls[0].Value)
}

func TestRequestIDCorrelation(t *testing.T) {
	monitor, _, _, tracer := newTestMonitor()
	ctx := context.Background()

	// Запускаем две команды с разными RequestID
	monitor.Started(ctx, &event.CommandStartedEvent{
		CommandName: "find", DatabaseName: "db1", RequestID: 10,
	})
	monitor.Started(ctx, &event.CommandStartedEvent{
		CommandName: "insert", DatabaseName: "db2", RequestID: 20,
	})

	// Завершаем в обратном порядке
	monitor.Succeeded(ctx, &event.CommandSucceededEvent{
		CommandFinishedEvent: event.CommandFinishedEvent{
			CommandName: "insert", DatabaseName: "db2", RequestID: 20, Duration: time.Millisecond,
		},
	})
	monitor.Failed(ctx, &event.CommandFailedEvent{
		CommandFinishedEvent: event.CommandFinishedEvent{
			CommandName: "find", DatabaseName: "db1", RequestID: 10, Duration: time.Millisecond,
		},
		Failure: errors.New("timeout"),
	})

	require.Len(t, tracer.Spans, 2)

	// Span 0 = find (started first), Span 1 = insert
	assert.Equal(t, "mongodb find", tracer.Spans[0].Name)
	assert.Equal(t, observability.SpanStatusError, tracer.Spans[0].Status)
	assert.True(t, tracer.Spans[0].Ended)

	assert.Equal(t, "mongodb insert", tracer.Spans[1].Name) // no Command → no collection
	assert.Equal(t, observability.SpanStatusOK, tracer.Spans[1].Status)
	assert.True(t, tracer.Spans[1].Ended)
}

func TestStartedOnly_NoMetrics(t *testing.T) {
	monitor, logger, metrics, tracer := newTestMonitor()
	ctx := context.Background()

	monitor.Started(ctx, &event.CommandStartedEvent{
		CommandName:  "find",
		DatabaseName: "testdb",
		RequestID:    5,
	})

	// Logger: только Debug
	require.Len(t, logger.Entries, 1)
	assert.Equal(t, "debug", logger.Entries[0].Level)

	// Tracer: span создан, но не завершён
	require.Len(t, tracer.Spans, 1)
	assert.False(t, tracer.Spans[0].Ended)

	// Metrics: метрики созданы, но вызовов нет
	counter := metrics.Counters["mongodb_commands_total"]
	require.NotNil(t, counter)
	assert.Empty(t, counter.Calls)

	histogram := metrics.Histograms["mongodb_command_duration_seconds"]
	require.NotNil(t, histogram)
	assert.Empty(t, histogram.Calls)
}

func TestSucceeded_WithoutStarted(t *testing.T) {
	monitor, logger, metrics, tracer := newTestMonitor()
	ctx := context.Background()

	// Succeeded без предшествующего Started — спан не найден в sync.Map
	monitor.Succeeded(ctx, &event.CommandSucceededEvent{
		CommandFinishedEvent: event.CommandFinishedEvent{
			CommandName:  "find",
			DatabaseName: "testdb",
			RequestID:    999,
			Duration:     10 * time.Millisecond,
		},
	})

	// Tracer: спан не создавался
	assert.Empty(t, tracer.Spans)

	// Logger: только Succeeded лог (без Started Debug)
	require.Len(t, logger.Entries, 1)
	assert.Equal(t, "debug", logger.Entries[0].Level)
	assert.Equal(t, "mongodb command succeeded", logger.Entries[0].Msg)

	// Metrics: записаны (metrics не зависят от tracing)
	counter := metrics.Counters["mongodb_commands_total"]
	require.NotNil(t, counter)
	require.Len(t, counter.Calls, 1)
	assertAttr(t, counter.Calls[0].Attrs, "status", "ok")
}

func TestFailed_WithoutStarted(t *testing.T) {
	monitor, logger, metrics, tracer := newTestMonitor()
	ctx := context.Background()

	// Failed без предшествующего Started — спан не найден в sync.Map
	monitor.Failed(ctx, &event.CommandFailedEvent{
		CommandFinishedEvent: event.CommandFinishedEvent{
			CommandName:  "insert",
			DatabaseName: "testdb",
			RequestID:    888,
			Duration:     5 * time.Millisecond,
		},
		Failure: errors.New("timeout"),
	})

	// Tracer: спан не создавался
	assert.Empty(t, tracer.Spans)

	// Logger: только Failed лог (без Started Debug)
	require.Len(t, logger.Entries, 1)
	assert.Equal(t, "error", logger.Entries[0].Level)

	// Metrics: записаны
	counter := metrics.Counters["mongodb_commands_total"]
	require.NotNil(t, counter)
	require.Len(t, counter.Calls, 1)
	assertAttr(t, counter.Calls[0].Attrs, "status", "error")
}

func mustBSONCommand(t *testing.T, command bson.D) bson.Raw {
	t.Helper()
	raw, err := bson.Marshal(command)
	require.NoError(t, err)
	return raw
}

func TestComment_SpanNameAndLogs(t *testing.T) {
	monitor, logger, _, tracer := newTestMonitor()
	ctx := context.Background()

	cmd := mustBSONCommand(t, bson.D{
		{Key: "find", Value: "users"},
		{Key: "comment", Value: "getUserById"},
	})

	monitor.Started(ctx, &event.CommandStartedEvent{
		Command:      cmd,
		CommandName:  "find",
		DatabaseName: "testdb",
		RequestID:    42,
	})

	monitor.Succeeded(ctx, &event.CommandSucceededEvent{
		CommandFinishedEvent: event.CommandFinishedEvent{
			CommandName:  "find",
			DatabaseName: "testdb",
			RequestID:    42,
			Duration:     10 * time.Millisecond,
		},
	})

	// Tracer: span name = comment (overrides "find users"), db.operation = command name
	require.Len(t, tracer.Spans, 1)
	span := tracer.Spans[0]
	assert.Equal(t, "mongodb getUserById", span.Name)
	assert.Equal(t, "find", span.Attributes["db.operation"])
	assert.Equal(t, "users", span.Attributes["db.mongodb.collection"])

	// Logger: db.comment в обоих записях
	require.Len(t, logger.Entries, 2)
	assertField(t, logger.Entries[0].Fields, "db.comment", "getUserById")
	assertField(t, logger.Entries[1].Fields, "db.comment", "getUserById")
}

func TestComment_NoComment_FallbackToCommandName(t *testing.T) {
	monitor, logger, _, tracer := newTestMonitor()
	ctx := context.Background()

	// Команда без comment
	cmd := mustBSONCommand(t, bson.D{
		{Key: "find", Value: "users"},
	})

	monitor.Started(ctx, &event.CommandStartedEvent{
		Command:      cmd,
		CommandName:  "find",
		DatabaseName: "testdb",
		RequestID:    43,
	})

	monitor.Succeeded(ctx, &event.CommandSucceededEvent{
		CommandFinishedEvent: event.CommandFinishedEvent{
			CommandName:  "find",
			DatabaseName: "testdb",
			RequestID:    43,
			Duration:     5 * time.Millisecond,
		},
	})

	// Tracer: span name = "command collection" (no comment)
	require.Len(t, tracer.Spans, 1)
	assert.Equal(t, "mongodb find users", tracer.Spans[0].Name)
	assert.Equal(t, "users", tracer.Spans[0].Attributes["db.mongodb.collection"])

	// Logger: нет поля db.comment
	for _, entry := range logger.Entries {
		for _, f := range entry.Fields {
			assert.NotEqual(t, "db.comment", f.Key(), "db.comment should not be present")
		}
	}
}

func TestComment_Failed_PropagatesComment(t *testing.T) {
	monitor, logger, _, tracer := newTestMonitor()
	ctx := context.Background()

	cmd := mustBSONCommand(t, bson.D{
		{Key: "insert", Value: "orders"},
		{Key: "comment", Value: "createOrder"},
	})

	monitor.Started(ctx, &event.CommandStartedEvent{
		Command:      cmd,
		CommandName:  "insert",
		DatabaseName: "testdb",
		RequestID:    50,
	})

	monitor.Failed(ctx, &event.CommandFailedEvent{
		CommandFinishedEvent: event.CommandFinishedEvent{
			CommandName:  "insert",
			DatabaseName: "testdb",
			RequestID:    50,
			Duration:     20 * time.Millisecond,
		},
		Failure: errors.New("duplicate key"),
	})

	// Tracer: span name = comment
	require.Len(t, tracer.Spans, 1)
	assert.Equal(t, "mongodb createOrder", tracer.Spans[0].Name)
	assert.Equal(t, observability.SpanStatusError, tracer.Spans[0].Status)

	// Logger: db.comment в обоих записях (started + failed)
	require.Len(t, logger.Entries, 2)
	assertField(t, logger.Entries[0].Fields, "db.comment", "createOrder")
	assertField(t, logger.Entries[1].Fields, "db.comment", "createOrder")
}

func TestComment_NonStringComment_Ignored(t *testing.T) {
	monitor, _, _, tracer := newTestMonitor()
	ctx := context.Background()

	// comment как число — не строка, должен быть проигнорирован
	cmd := mustBSONCommand(t, bson.D{
		{Key: "find", Value: "users"},
		{Key: "comment", Value: 12345},
	})

	monitor.Started(ctx, &event.CommandStartedEvent{
		Command:      cmd,
		CommandName:  "find",
		DatabaseName: "testdb",
		RequestID:    60,
	})

	// Span name = "command collection" (non-string comment ignored)
	require.Len(t, tracer.Spans, 1)
	assert.Equal(t, "mongodb find users", tracer.Spans[0].Name)
}

func TestComment_EmptyStringComment_Ignored(t *testing.T) {
	monitor, logger, _, tracer := newTestMonitor()
	ctx := context.Background()

	cmd := mustBSONCommand(t, bson.D{
		{Key: "find", Value: "users"},
		{Key: "comment", Value: ""},
	})

	monitor.Started(ctx, &event.CommandStartedEvent{
		Command:      cmd,
		CommandName:  "find",
		DatabaseName: "testdb",
		RequestID:    70,
	})

	monitor.Succeeded(ctx, &event.CommandSucceededEvent{
		CommandFinishedEvent: event.CommandFinishedEvent{
			CommandName:  "find",
			DatabaseName: "testdb",
			RequestID:    70,
			Duration:     time.Millisecond,
		},
	})

	// Span name = "command collection" (empty comment ignored)
	require.Len(t, tracer.Spans, 1)
	assert.Equal(t, "mongodb find users", tracer.Spans[0].Name)

	// Logger: нет поля db.comment
	for _, entry := range logger.Entries {
		for _, f := range entry.Fields {
			assert.NotEqual(t, "db.comment", f.Key())
		}
	}
}

func TestComment_NilCommand_NoComment(t *testing.T) {
	monitor, _, _, tracer := newTestMonitor()
	ctx := context.Background()

	// Command = nil (bson.Raw по умолчанию)
	monitor.Started(ctx, &event.CommandStartedEvent{
		CommandName:  "ping",
		DatabaseName: "admin",
		RequestID:    80,
	})

	require.Len(t, tracer.Spans, 1)
	assert.Equal(t, "mongodb ping", tracer.Spans[0].Name)
}

func TestComment_CorrelationByRequestID(t *testing.T) {
	monitor, logger, _, _ := newTestMonitor()
	ctx := context.Background()

	// Две команды: одна с comment, другая без
	cmdWithComment := mustBSONCommand(t, bson.D{
		{Key: "find", Value: "users"},
		{Key: "comment", Value: "getUserById"},
	})
	cmdNoComment := mustBSONCommand(t, bson.D{
		{Key: "insert", Value: "logs"},
	})

	monitor.Started(ctx, &event.CommandStartedEvent{
		Command: cmdWithComment, CommandName: "find", DatabaseName: "db1", RequestID: 100,
	})
	monitor.Started(ctx, &event.CommandStartedEvent{
		Command: cmdNoComment, CommandName: "insert", DatabaseName: "db1", RequestID: 200,
	})

	// Завершаем в обратном порядке
	monitor.Succeeded(ctx, &event.CommandSucceededEvent{
		CommandFinishedEvent: event.CommandFinishedEvent{
			CommandName: "insert", DatabaseName: "db1", RequestID: 200, Duration: time.Millisecond,
		},
	})
	monitor.Succeeded(ctx, &event.CommandSucceededEvent{
		CommandFinishedEvent: event.CommandFinishedEvent{
			CommandName: "find", DatabaseName: "db1", RequestID: 100, Duration: time.Millisecond,
		},
	})

	// 4 лога: started(find) + started(insert) + succeeded(insert) + succeeded(find)
	require.Len(t, logger.Entries, 4)

	// succeeded insert (RequestID=200) — без db.comment
	insertSucceeded := logger.Entries[2]
	for _, f := range insertSucceeded.Fields {
		assert.NotEqual(t, "db.comment", f.Key(), "insert should have no db.comment")
	}

	// succeeded find (RequestID=100) — с db.comment
	findSucceeded := logger.Entries[3]
	assertField(t, findSucceeded.Fields, "db.comment", "getUserById")
}

func assertField(t *testing.T, fields []observability.Field, key string, want any) {
	t.Helper()
	for _, f := range fields {
		if f.Key() == key {
			assert.Equal(t, want, f.Value(), "field %s", key)
			return
		}
	}
	t.Errorf("field %s not found", key)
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
