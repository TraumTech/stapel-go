package observabilitypgx

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/TraumTech/stapel-go/observability"
	"github.com/TraumTech/stapel-go/observability/apitest"
)

func newTestTracer() (*Tracer, *apitest.Logger, *apitest.Metrics, *apitest.Tracer) {
	logger := &apitest.Logger{}
	metrics := apitest.NewMetrics()
	tracer := &apitest.Tracer{}
	obs := observability.New("test", "test", logger, metrics, tracer)

	return NewTracer(obs), logger, metrics, tracer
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

func assertHasField(t *testing.T, fields []observability.Field, key string) {
	t.Helper()

	for _, f := range fields {
		if f.Key() == key {
			return
		}
	}

	t.Errorf("field %s not found", key)
}

// --- Query ---

func TestQuery_Success(t *testing.T) {
	tr, logger, metrics, tracer := newTestTracer()
	ctx := context.Background()

	ctx = tr.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{
		SQL:  "SELECT * FROM users WHERE id = $1",
		Args: []any{1},
	})
	tr.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{})

	// Logger: Debug with fields
	require.Len(t, logger.Entries, 1)
	entry := logger.Entries[0]
	assert.Equal(t, "debug", entry.Level)
	assert.Equal(t, "pgx query completed", entry.Msg)
	assertField(t, entry.Fields, "db.system", "postgresql")
	assertField(t, entry.Fields, "db.operation", "select")
	assertField(t, entry.Fields, "db.statement", "SELECT * FROM users WHERE id = $1")
	assertHasField(t, entry.Fields, "db.duration")

	// Tracer: span OK, name = "operation table"
	require.Len(t, tracer.Spans, 1)
	span := tracer.Spans[0]
	assert.Equal(t, "postgresql select users", span.Name)
	assert.Equal(t, observability.SpanKindClient, span.Kind)
	assert.Equal(t, "postgresql", span.Attributes["db.system"])
	assert.Equal(t, "select", span.Attributes["db.operation"])
	assert.Equal(t, "SELECT * FROM users WHERE id = $1", span.Attributes["db.statement"])
	assert.Equal(t, observability.SpanStatusOK, span.Status)
	assert.Empty(t, span.Errors)
	assert.True(t, span.Ended)

	// Metrics: status=ok
	counter := metrics.Counters["pgx_queries_total"]
	require.NotNil(t, counter)
	require.Len(t, counter.Calls, 1)
	assertAttr(t, counter.Calls[0].Attrs, "operation", "select")
	assertAttr(t, counter.Calls[0].Attrs, "status", "ok")

	histogram := metrics.Histograms["pgx_query_duration_seconds"]
	require.NotNil(t, histogram)
	require.Len(t, histogram.Calls, 1)
	assertAttr(t, histogram.Calls[0].Attrs, "operation", "select")
	assertAttr(t, histogram.Calls[0].Attrs, "status", "ok")
}

func TestQuery_Error(t *testing.T) {
	tr, logger, metrics, tracer := newTestTracer()
	ctx := context.Background()

	queryErr := errors.New("connection refused")
	ctx = tr.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{
		SQL: "UPDATE users SET name = $1 WHERE id = $2",
	})
	tr.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{Err: queryErr})

	// Logger: Error with fields
	require.Len(t, logger.Entries, 1)
	entry := logger.Entries[0]
	assert.Equal(t, "error", entry.Level)
	assert.Equal(t, "pgx query failed", entry.Msg)
	assertField(t, entry.Fields, "db.system", "postgresql")
	assertField(t, entry.Fields, "db.operation", "update")
	assertField(t, entry.Fields, "db.statement", "UPDATE users SET name = $1 WHERE id = $2")
	assertHasField(t, entry.Fields, "db.duration")
	assertField(t, entry.Fields, "error", queryErr)

	// Tracer: span Error
	span := tracer.Spans[0]
	assert.Equal(t, "postgresql update users", span.Name)
	assert.Equal(t, observability.SpanStatusError, span.Status)
	assert.Equal(t, queryErr.Error(), span.StatusDesc)
	require.Len(t, span.Errors, 1)
	assert.ErrorIs(t, span.Errors[0], queryErr)
	assert.True(t, span.Ended)

	// Metrics: status=error
	assertAttr(t, metrics.Counters["pgx_queries_total"].Calls[0].Attrs, "operation", "update")
	assertAttr(t, metrics.Counters["pgx_queries_total"].Calls[0].Attrs, "status", "error")
	assertAttr(t, metrics.Histograms["pgx_query_duration_seconds"].Calls[0].Attrs, "status", "error")
}

func TestQuery_EmptySQL(t *testing.T) {
	tr, logger, metrics, tracer := newTestTracer()
	ctx := context.Background()

	ctx = tr.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{SQL: ""})
	tr.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{})

	// Operation defaults to "query" for empty SQL
	require.Len(t, tracer.Spans, 1)
	assert.Equal(t, "postgresql query", tracer.Spans[0].Name)
	assert.Equal(t, "query", tracer.Spans[0].Attributes["db.operation"])

	assertField(t, logger.Entries[0].Fields, "db.operation", "query")
	assertAttr(t, metrics.Counters["pgx_queries_total"].Calls[0].Attrs, "operation", "query")
}

func TestQueryEnd_WithoutStart(t *testing.T) {
	tr, logger, metrics, tracer := newTestTracer()
	ctx := context.Background()

	// Call End without Start — should not panic, no logging/tracing/metrics
	tr.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{Err: errors.New("some error")})

	assert.Empty(t, logger.Entries)
	assert.Empty(t, tracer.Spans)
	assert.Empty(t, metrics.Counters["pgx_queries_total"].Calls)
}

func TestExtractOperation(t *testing.T) {
	tests := []struct {
		sql  string
		want string
	}{
		{"SELECT * FROM users", "select"},
		{"  INSERT INTO users (name) VALUES ($1)", "insert"},
		{"UPDATE users SET name = $1", "update"},
		{"DELETE FROM users WHERE id = $1", "delete"},
		{"\n\tSELECT 1", "select"},
		{"", "query"},
		{"   ", "query"},
	}

	for _, tt := range tests {
		t.Run(tt.want, func(t *testing.T) {
			assert.Equal(t, tt.want, extractOperation(tt.sql))
		})
	}
}

func TestExtractTableName(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want string
	}{
		{"select from", "SELECT * FROM users WHERE id = $1", "users"},
		{"select schema", "SELECT * FROM public.users", "public.users"},
		{"insert into", "INSERT INTO orders (id) VALUES ($1)", "orders"},
		{"update", "UPDATE products SET price = $1", "products"},
		{"delete from", "DELETE FROM sessions WHERE expired", "sessions"},
		{"join", "SELECT * FROM users JOIN orders ON users.id = orders.user_id", "users"},
		{"subquery", "SELECT * FROM (SELECT 1) AS sub", ""},
		{"no table", "SELECT 1", ""},
		{"empty", "", ""},
		{"quoted", `SELECT * FROM "MyTable" WHERE id = 1`, "mytable"},
		{"create table", "CREATE TABLE metrics (id int)", "metrics"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, extractTableName(tt.sql))
		})
	}
}

func TestSpanName(t *testing.T) {
	assert.Equal(t, "select users", spanName("select", "users"))
	assert.Equal(t, "select", spanName("select", ""))
	assert.Equal(t, "batch", spanName("batch", ""))
	assert.Equal(t, "copy_from public.users", spanName("copy_from", "public.users"))
}

// --- Batch ---

func TestBatch_Success(t *testing.T) {
	tr, logger, metrics, tracer := newTestTracer()
	ctx := context.Background()

	batch := &pgx.Batch{}
	batch.Queue("SELECT 1")
	batch.Queue("SELECT 2")

	ctx = tr.TraceBatchStart(ctx, nil, pgx.TraceBatchStartData{Batch: batch})
	tr.TraceBatchEnd(ctx, nil, pgx.TraceBatchEndData{})

	// Logger: Debug
	require.Len(t, logger.Entries, 1)
	assert.Equal(t, "debug", logger.Entries[0].Level)
	assert.Equal(t, "pgx query completed", logger.Entries[0].Msg)
	assertField(t, logger.Entries[0].Fields, "db.operation", "batch")

	// Tracer: span OK with batch size
	require.Len(t, tracer.Spans, 1)
	span := tracer.Spans[0]
	assert.Equal(t, "postgresql batch", span.Name)
	assert.Equal(t, 2, span.Attributes["db.batch.size"])
	assert.Equal(t, "postgresql", span.Attributes["db.system"])
	assert.Equal(t, observability.SpanStatusOK, span.Status)
	assert.True(t, span.Ended)

	// Metrics: operation=batch, status=ok
	assertAttr(t, metrics.Counters["pgx_queries_total"].Calls[0].Attrs, "operation", "batch")
	assertAttr(t, metrics.Counters["pgx_queries_total"].Calls[0].Attrs, "status", "ok")
}

func TestBatch_Error(t *testing.T) {
	tr, logger, metrics, tracer := newTestTracer()
	ctx := context.Background()

	batch := &pgx.Batch{}
	batch.Queue("INSERT INTO users (name) VALUES ($1)", "test")

	batchErr := errors.New("batch failed")
	ctx = tr.TraceBatchStart(ctx, nil, pgx.TraceBatchStartData{Batch: batch})
	tr.TraceBatchEnd(ctx, nil, pgx.TraceBatchEndData{Err: batchErr})

	// Logger: Error
	require.Len(t, logger.Entries, 1)
	assert.Equal(t, "error", logger.Entries[0].Level)
	assert.Equal(t, "pgx query failed", logger.Entries[0].Msg)
	assertField(t, logger.Entries[0].Fields, "error", batchErr)

	// Tracer: span Error
	span := tracer.Spans[0]
	assert.Equal(t, observability.SpanStatusError, span.Status)
	require.Len(t, span.Errors, 1)
	assert.ErrorIs(t, span.Errors[0], batchErr)

	// Metrics: status=error
	assertAttr(t, metrics.Counters["pgx_queries_total"].Calls[0].Attrs, "status", "error")
}

func TestBatch_QueryError(t *testing.T) {
	tr, logger, _, _ := newTestTracer()
	ctx := context.Background()

	batch := &pgx.Batch{}
	batch.Queue("INSERT INTO users (name) VALUES ($1)", "test")

	ctx = tr.TraceBatchStart(ctx, nil, pgx.TraceBatchStartData{Batch: batch})

	queryErr := errors.New("unique constraint violation")
	tr.TraceBatchQuery(ctx, nil, pgx.TraceBatchQueryData{
		SQL: "INSERT INTO users (name) VALUES ($1)",
		Err: queryErr,
	})

	tr.TraceBatchEnd(ctx, nil, pgx.TraceBatchEndData{Err: queryErr})

	// Two log entries: batch query error + batch end error
	require.Len(t, logger.Entries, 2)

	assert.Equal(t, "error", logger.Entries[0].Level)
	assert.Equal(t, "pgx batch query failed", logger.Entries[0].Msg)
	assertField(t, logger.Entries[0].Fields, "db.statement", "INSERT INTO users (name) VALUES ($1)")
	assertField(t, logger.Entries[0].Fields, "db.operation", "insert")
	assertField(t, logger.Entries[0].Fields, "error", queryErr)

	assert.Equal(t, "error", logger.Entries[1].Level)
	assert.Equal(t, "pgx query failed", logger.Entries[1].Msg)
}

func TestBatch_QuerySuccess(t *testing.T) {
	tr, logger, _, _ := newTestTracer()
	ctx := context.Background()

	batch := &pgx.Batch{}
	batch.Queue("SELECT 1")

	ctx = tr.TraceBatchStart(ctx, nil, pgx.TraceBatchStartData{Batch: batch})

	// Successful batch query — no log entry
	tr.TraceBatchQuery(ctx, nil, pgx.TraceBatchQueryData{
		SQL: "SELECT 1",
	})

	tr.TraceBatchEnd(ctx, nil, pgx.TraceBatchEndData{})

	// Only one entry from TraceBatchEnd (debug), none from TraceBatchQuery
	require.Len(t, logger.Entries, 1)
	assert.Equal(t, "debug", logger.Entries[0].Level)
}

func TestBatchEnd_WithoutStart(t *testing.T) {
	tr, logger, metrics, tracer := newTestTracer()
	ctx := context.Background()

	tr.TraceBatchEnd(ctx, nil, pgx.TraceBatchEndData{Err: errors.New("err")})

	assert.Empty(t, logger.Entries)
	assert.Empty(t, tracer.Spans)
	assert.Empty(t, metrics.Counters["pgx_queries_total"].Calls)
}

// --- Connect ---

func TestConnect_Success(t *testing.T) {
	tr, logger, metrics, tracer := newTestTracer()
	ctx := context.Background()

	ctx = tr.TraceConnectStart(ctx, pgx.TraceConnectStartData{})
	tr.TraceConnectEnd(ctx, pgx.TraceConnectEndData{})

	// Logger: Debug
	require.Len(t, logger.Entries, 1)
	assert.Equal(t, "debug", logger.Entries[0].Level)
	assertField(t, logger.Entries[0].Fields, "db.operation", "connect")

	// Tracer: span OK
	require.Len(t, tracer.Spans, 1)
	assert.Equal(t, "postgresql connect", tracer.Spans[0].Name)
	assert.Equal(t, observability.SpanKindClient, tracer.Spans[0].Kind)
	assert.Equal(t, "postgresql", tracer.Spans[0].Attributes["db.system"])
	assert.Equal(t, observability.SpanStatusOK, tracer.Spans[0].Status)
	assert.True(t, tracer.Spans[0].Ended)

	// Metrics: operation=connect, status=ok
	assertAttr(t, metrics.Counters["pgx_queries_total"].Calls[0].Attrs, "operation", "connect")
	assertAttr(t, metrics.Counters["pgx_queries_total"].Calls[0].Attrs, "status", "ok")
}

func TestConnect_Error(t *testing.T) {
	tr, logger, metrics, tracer := newTestTracer()
	ctx := context.Background()

	connErr := errors.New("connection refused")
	ctx = tr.TraceConnectStart(ctx, pgx.TraceConnectStartData{})
	tr.TraceConnectEnd(ctx, pgx.TraceConnectEndData{Err: connErr})

	// Logger: Error
	require.Len(t, logger.Entries, 1)
	assert.Equal(t, "error", logger.Entries[0].Level)
	assertField(t, logger.Entries[0].Fields, "error", connErr)

	// Tracer: span Error
	span := tracer.Spans[0]
	assert.Equal(t, observability.SpanStatusError, span.Status)
	require.Len(t, span.Errors, 1)
	assert.ErrorIs(t, span.Errors[0], connErr)

	// Metrics: status=error
	assertAttr(t, metrics.Counters["pgx_queries_total"].Calls[0].Attrs, "status", "error")
}

func TestConnectEnd_WithoutStart(t *testing.T) {
	tr, logger, metrics, tracer := newTestTracer()
	ctx := context.Background()

	tr.TraceConnectEnd(ctx, pgx.TraceConnectEndData{Err: errors.New("err")})

	assert.Empty(t, logger.Entries)
	assert.Empty(t, tracer.Spans)
	assert.Empty(t, metrics.Counters["pgx_queries_total"].Calls)
}

// --- Prepare ---

func TestPrepare_Success(t *testing.T) {
	tr, logger, metrics, tracer := newTestTracer()
	ctx := context.Background()

	ctx = tr.TracePrepareStart(ctx, nil, pgx.TracePrepareStartData{
		Name: "get_user",
		SQL:  "SELECT * FROM users WHERE id = $1",
	})
	tr.TracePrepareEnd(ctx, nil, pgx.TracePrepareEndData{})

	// Logger: Debug
	require.Len(t, logger.Entries, 1)
	assert.Equal(t, "debug", logger.Entries[0].Level)
	assertField(t, logger.Entries[0].Fields, "db.operation", "prepare")
	assertField(t, logger.Entries[0].Fields, "db.statement", "SELECT * FROM users WHERE id = $1")

	// Tracer: span OK
	require.Len(t, tracer.Spans, 1)
	assert.Equal(t, "postgresql prepare users", tracer.Spans[0].Name)
	assert.Equal(t, "SELECT * FROM users WHERE id = $1", tracer.Spans[0].Attributes["db.statement"])
	assert.Equal(t, observability.SpanStatusOK, tracer.Spans[0].Status)
	assert.True(t, tracer.Spans[0].Ended)

	// Metrics: operation=prepare, status=ok
	assertAttr(t, metrics.Counters["pgx_queries_total"].Calls[0].Attrs, "operation", "prepare")
	assertAttr(t, metrics.Counters["pgx_queries_total"].Calls[0].Attrs, "status", "ok")
}

func TestPrepare_Error(t *testing.T) {
	tr, logger, metrics, tracer := newTestTracer()
	ctx := context.Background()

	prepErr := errors.New("syntax error")
	ctx = tr.TracePrepareStart(ctx, nil, pgx.TracePrepareStartData{
		Name: "bad_stmt",
		SQL:  "SELEC * FROM",
	})
	tr.TracePrepareEnd(ctx, nil, pgx.TracePrepareEndData{Err: prepErr})

	// Logger: Error
	require.Len(t, logger.Entries, 1)
	assert.Equal(t, "error", logger.Entries[0].Level)
	assertField(t, logger.Entries[0].Fields, "error", prepErr)

	// Tracer: span Error
	assert.Equal(t, observability.SpanStatusError, tracer.Spans[0].Status)
	require.Len(t, tracer.Spans[0].Errors, 1)

	// Metrics: status=error
	assertAttr(t, metrics.Counters["pgx_queries_total"].Calls[0].Attrs, "status", "error")
}

func TestPrepare_AlreadyPrepared(t *testing.T) {
	tr, logger, metrics, tracer := newTestTracer()
	ctx := context.Background()

	ctx = tr.TracePrepareStart(ctx, nil, pgx.TracePrepareStartData{
		Name: "get_user",
		SQL:  "SELECT * FROM users WHERE id = $1",
	})
	tr.TracePrepareEnd(ctx, nil, pgx.TracePrepareEndData{AlreadyPrepared: true})

	// AlreadyPrepared with no error is still success
	require.Len(t, logger.Entries, 1)
	assert.Equal(t, "debug", logger.Entries[0].Level)

	assert.Equal(t, observability.SpanStatusOK, tracer.Spans[0].Status)
	assertAttr(t, metrics.Counters["pgx_queries_total"].Calls[0].Attrs, "status", "ok")
}

func TestPrepareEnd_WithoutStart(t *testing.T) {
	tr, logger, metrics, tracer := newTestTracer()
	ctx := context.Background()

	tr.TracePrepareEnd(ctx, nil, pgx.TracePrepareEndData{Err: errors.New("err")})

	assert.Empty(t, logger.Entries)
	assert.Empty(t, tracer.Spans)
	assert.Empty(t, metrics.Counters["pgx_queries_total"].Calls)
}

// --- CopyFrom ---

func TestCopyFrom_Success(t *testing.T) {
	tr, logger, metrics, tracer := newTestTracer()
	ctx := context.Background()

	ctx = tr.TraceCopyFromStart(ctx, nil, pgx.TraceCopyFromStartData{
		TableName:   pgx.Identifier{"public", "users"},
		ColumnNames: []string{"id", "name"},
	})
	tr.TraceCopyFromEnd(ctx, nil, pgx.TraceCopyFromEndData{})

	// Logger: Debug with table name as statement
	require.Len(t, logger.Entries, 1)
	assert.Equal(t, "debug", logger.Entries[0].Level)
	assertField(t, logger.Entries[0].Fields, "db.operation", "copy_from")
	assertField(t, logger.Entries[0].Fields, "db.statement", "public.users")

	// Tracer: span OK with table name
	require.Len(t, tracer.Spans, 1)
	assert.Equal(t, "postgresql copy_from public.users", tracer.Spans[0].Name)
	assert.Equal(t, "public.users", tracer.Spans[0].Attributes["db.statement"])
	assert.Equal(t, observability.SpanStatusOK, tracer.Spans[0].Status)
	assert.True(t, tracer.Spans[0].Ended)

	// Metrics: operation=copy_from, status=ok
	assertAttr(t, metrics.Counters["pgx_queries_total"].Calls[0].Attrs, "operation", "copy_from")
	assertAttr(t, metrics.Counters["pgx_queries_total"].Calls[0].Attrs, "status", "ok")
}

func TestCopyFrom_Error(t *testing.T) {
	tr, logger, metrics, tracer := newTestTracer()
	ctx := context.Background()

	copyErr := errors.New("copy failed")
	ctx = tr.TraceCopyFromStart(ctx, nil, pgx.TraceCopyFromStartData{
		TableName:   pgx.Identifier{"users"},
		ColumnNames: []string{"id", "name"},
	})
	tr.TraceCopyFromEnd(ctx, nil, pgx.TraceCopyFromEndData{Err: copyErr})

	// Logger: Error
	require.Len(t, logger.Entries, 1)
	assert.Equal(t, "error", logger.Entries[0].Level)
	assertField(t, logger.Entries[0].Fields, "db.statement", "users")
	assertField(t, logger.Entries[0].Fields, "error", copyErr)

	// Tracer: span Error
	assert.Equal(t, observability.SpanStatusError, tracer.Spans[0].Status)
	require.Len(t, tracer.Spans[0].Errors, 1)
	assert.ErrorIs(t, tracer.Spans[0].Errors[0], copyErr)

	// Metrics: status=error
	assertAttr(t, metrics.Counters["pgx_queries_total"].Calls[0].Attrs, "status", "error")
}

func TestCopyFromEnd_WithoutStart(t *testing.T) {
	tr, logger, metrics, tracer := newTestTracer()
	ctx := context.Background()

	tr.TraceCopyFromEnd(ctx, nil, pgx.TraceCopyFromEndData{Err: errors.New("err")})

	assert.Empty(t, logger.Entries)
	assert.Empty(t, tracer.Spans)
	assert.Empty(t, metrics.Counters["pgx_queries_total"].Calls)
}

// --- Metrics ---

func TestMetrics_HistogramDuration(t *testing.T) {
	tr, _, metrics, _ := newTestTracer()
	ctx := context.Background()

	ctx = tr.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{SQL: "SELECT 1"})
	tr.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{})

	histogram := metrics.Histograms["pgx_query_duration_seconds"]
	require.NotNil(t, histogram)
	require.Len(t, histogram.Calls, 1)
	assert.Greater(t, histogram.Calls[0].Value, float64(0))
}

func TestMetrics_ErrorAndSuccessLabels(t *testing.T) {
	tr, _, metrics, _ := newTestTracer()
	ctx := context.Background()

	// Success
	ctx1 := tr.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{SQL: "SELECT 1"})
	tr.TraceQueryEnd(ctx1, nil, pgx.TraceQueryEndData{})

	// Error
	ctx2 := tr.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{SQL: "SELECT bad"})
	tr.TraceQueryEnd(ctx2, nil, pgx.TraceQueryEndData{Err: errors.New("fail")})

	counter := metrics.Counters["pgx_queries_total"]
	require.Len(t, counter.Calls, 2)
	assertAttr(t, counter.Calls[0].Attrs, "status", "ok")
	assertAttr(t, counter.Calls[1].Attrs, "status", "error")
}

// --- Logging fields ---

func TestLogging_SuccessFields(t *testing.T) {
	tr, logger, _, _ := newTestTracer()
	ctx := context.Background()

	ctx = tr.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{
		SQL: "DELETE FROM sessions WHERE expired_at < $1",
	})
	tr.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{})

	require.Len(t, logger.Entries, 1)
	entry := logger.Entries[0]
	assert.Equal(t, "debug", entry.Level)
	assertField(t, entry.Fields, "db.system", "postgresql")
	assertField(t, entry.Fields, "db.operation", "delete")
	assertField(t, entry.Fields, "db.statement", "DELETE FROM sessions WHERE expired_at < $1")

	// db.duration should be a time.Duration > 0
	for _, f := range entry.Fields {
		if f.Key() == "db.duration" {
			dur, ok := f.Value().(time.Duration)
			require.True(t, ok, "db.duration should be time.Duration")
			assert.Greater(t, dur, time.Duration(0))
		}
	}
}

func TestLogging_ErrorFields(t *testing.T) {
	tr, logger, _, _ := newTestTracer()
	ctx := context.Background()

	queryErr := errors.New("relation does not exist")
	ctx = tr.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{
		SQL: "INSERT INTO missing_table VALUES ($1)",
	})
	tr.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{Err: queryErr})

	require.Len(t, logger.Entries, 1)
	entry := logger.Entries[0]
	assert.Equal(t, "error", entry.Level)
	assertField(t, entry.Fields, "db.system", "postgresql")
	assertField(t, entry.Fields, "db.operation", "insert")
	assertField(t, entry.Fields, "db.statement", "INSERT INTO missing_table VALUES ($1)")
	assertHasField(t, entry.Fields, "db.duration")
	assertField(t, entry.Fields, "error", queryErr)
}

func TestQuery_ErrNoRows_NotAFailure(t *testing.T) {
	tr, logger, metrics, tracer := newTestTracer()
	ctx := context.Background()

	ctx = tr.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{
		SQL: "SELECT * FROM users WHERE id = $1",
	})
	tr.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{Err: pgx.ErrNoRows})

	// Logger: уровень успеха, не Error
	require.Len(t, logger.Entries, 1)
	entry := logger.Entries[0]
	assert.Equal(t, "debug", entry.Level)
	assert.Equal(t, "pgx query completed", entry.Msg)

	// Tracer: span OK, без RecordError
	require.Len(t, tracer.Spans, 1)
	span := tracer.Spans[0]
	assert.Equal(t, observability.SpanStatusOK, span.Status)
	assert.Empty(t, span.Errors)

	// Metrics: status=ok
	assertAttr(t, metrics.Counters["pgx_queries_total"].Calls[0].Attrs, "status", "ok")
	assertAttr(t, metrics.Histograms["pgx_query_duration_seconds"].Calls[0].Attrs, "status", "ok")
}

func TestQuery_WrappedErrNoRows_NotAFailure(t *testing.T) {
	tr, logger, metrics, tracer := newTestTracer()
	ctx := context.Background()

	ctx = tr.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{SQL: "SELECT 1"})
	tr.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{
		Err: fmt.Errorf("get user: %w", pgx.ErrNoRows),
	})

	require.Len(t, logger.Entries, 1)
	assert.Equal(t, "debug", logger.Entries[0].Level)
	assert.Equal(t, observability.SpanStatusOK, tracer.Spans[0].Status)
	assertAttr(t, metrics.Counters["pgx_queries_total"].Calls[0].Attrs, "status", "ok")
}

func TestQuery_WithoutStatement(t *testing.T) {
	logger := &apitest.Logger{}
	metrics := apitest.NewMetrics()
	tracer := &apitest.Tracer{}
	obs := observability.New("test", "test", logger, metrics, tracer)
	tr := NewTracer(obs, WithoutStatement())
	ctx := context.Background()

	queryErr := errors.New("syntax error")
	ctx = tr.TraceQueryStart(ctx, nil, pgx.TraceQueryStartData{
		SQL: "INSERT INTO users (email) VALUES ('secret@example.com')",
	})
	tr.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{Err: queryErr})

	// Спан: нет атрибута db.statement, операция и таблица остаются
	require.Len(t, tracer.Spans, 1)
	span := tracer.Spans[0]
	_, hasStatement := span.Attributes["db.statement"]
	assert.False(t, hasStatement, "db.statement не должен попадать в спан")
	assert.Equal(t, "postgresql insert users", span.Name)
	assert.Equal(t, "insert", span.Attributes["db.operation"])

	// Лог: db.statement пустой
	require.Len(t, logger.Entries, 1)
	assertField(t, logger.Entries[0].Fields, "db.statement", "")
	assertField(t, logger.Entries[0].Fields, "db.operation", "insert")
}

func TestBatchQuery_WithoutStatement(t *testing.T) {
	logger := &apitest.Logger{}
	obs := observability.New("test", "test", logger, apitest.NewMetrics(), &apitest.Tracer{})
	tr := NewTracer(obs, WithoutStatement())

	tr.TraceBatchQuery(context.Background(), nil, pgx.TraceBatchQueryData{
		SQL: "UPDATE accounts SET balance = 100 WHERE id = 1",
		Err: errors.New("constraint violation"),
	})

	require.Len(t, logger.Entries, 1)
	assertField(t, logger.Entries[0].Fields, "db.statement", "")
	assertField(t, logger.Entries[0].Fields, "db.operation", "update")
}
