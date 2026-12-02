package observabilitypgx

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/TraumTech/stapel-go/observability"
)

// Context keys for storing traceData between Start/End calls.
type (
	queryCtxKey    struct{}
	batchCtxKey    struct{}
	connectCtxKey  struct{}
	prepareCtxKey  struct{}
	copyFromCtxKey struct{}
)

// traceData holds span and timing information between Start and End calls.
type traceData struct {
	span  observability.Span
	start time.Time
	sql   string
	op    string
}

// Tracer combines logging, metrics, and tracing collectors for pgx operations.
// It implements pgx.QueryTracer, pgx.BatchTracer, pgx.ConnectTracer,
// pgx.PrepareTracer, and pgx.CopyFromTracer.
type Tracer struct {
	logging          *loggingCollector
	metrics          *metricsCollector
	tracing          *tracingCollector
	includeStatement bool
}

// isFailure определяет, считается ли ошибка операции сбоем. pgx.ErrNoRows —
// штатный результат запроса (строки не найдены), а не ошибка: не попадает в
// Error-логи, span status и метрики со status="error". Аналогично redis.Nil
// в observabilityredis.
func isFailure(err error) bool {
	return err != nil && !errors.Is(err, pgx.ErrNoRows)
}

// Compile-time interface checks.
var (
	_ pgx.QueryTracer    = (*Tracer)(nil)
	_ pgx.BatchTracer    = (*Tracer)(nil)
	_ pgx.ConnectTracer  = (*Tracer)(nil)
	_ pgx.PrepareTracer  = (*Tracer)(nil)
	_ pgx.CopyFromTracer = (*Tracer)(nil)
)

// TracerOption конфигурирует Tracer.
type TracerOption func(*tracerOptions)

type tracerOptions struct {
	successLevel     *observability.Level
	excludeStatement bool
}

// WithSuccessLogLevel задаёт уровень логирования успешных pgx запросов.
// Приоритет: опция > OBSERVABILITY_PGX_SUCCESS_LOG_LEVEL > DEBUG.
func WithSuccessLogLevel(level observability.Level) TracerOption {
	return func(o *tracerOptions) {
		o.successLevel = &level
	}
}

// WithoutStatement отключает запись текста SQL (db.statement) в спаны и логи.
// Используйте, когда литералы запросов могут содержать чувствительные данные
// (PII), которые не должны попадать в логи и трассировки.
func WithoutStatement() TracerOption {
	return func(o *tracerOptions) {
		o.excludeStatement = true
	}
}

// NewTracer creates a Tracer from Observer for observability of pgx operations.
func NewTracer(obs observability.Observer, opts ...TracerOption) *Tracer {
	o := &tracerOptions{}
	for _, opt := range opts {
		opt(o)
	}

	successLevel := successLogLevelFromEnv()
	if o.successLevel != nil {
		successLevel = *o.successLevel
	}

	return &Tracer{
		logging:          newLoggingCollector(obs, successLevel),
		metrics:          newMetricsCollector(obs),
		tracing:          newTracingCollector(obs),
		includeStatement: !o.excludeStatement,
	}
}

// statement возвращает sql для записи в спаны/логи или пустую строку,
// если запись текста запросов отключена через WithoutStatement.
func (t *Tracer) statement(sql string) string {
	if t.includeStatement {
		return sql
	}
	return ""
}

// --- QueryTracer ---

func (t *Tracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	op := extractOperation(data.SQL)
	ctx, span := t.tracing.start(ctx, spanName(op, extractTableName(data.SQL)), op)
	if t.includeStatement {
		span.SetAttributes(observability.String("db.statement", data.SQL))
	}

	return context.WithValue(ctx, queryCtxKey{}, &traceData{span: span, start: time.Now(), sql: t.statement(data.SQL), op: op})
}

func (t *Tracer) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData) {
	td, ok := ctx.Value(queryCtxKey{}).(*traceData)
	if !ok {
		return
	}

	dur := time.Since(td.start)
	t.tracing.end(td.span, data.Err)
	t.metrics.record(ctx, td.op, dur, data.Err)
	t.logging.log(ctx, td.op, td.sql, dur, data.Err)
}

// --- BatchTracer ---

func (t *Tracer) TraceBatchStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceBatchStartData) context.Context {
	ctx, span := t.tracing.start(ctx, "batch", "batch")
	span.SetAttributes(observability.Int("db.batch.size", data.Batch.Len()))

	return context.WithValue(ctx, batchCtxKey{}, &traceData{span: span, start: time.Now(), op: "batch"})
}

func (t *Tracer) TraceBatchQuery(ctx context.Context, _ *pgx.Conn, data pgx.TraceBatchQueryData) {
	t.logging.logBatchQuery(ctx, extractOperation(data.SQL), t.statement(data.SQL), data.Err)
}

func (t *Tracer) TraceBatchEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceBatchEndData) {
	td, ok := ctx.Value(batchCtxKey{}).(*traceData)
	if !ok {
		return
	}

	dur := time.Since(td.start)
	t.tracing.end(td.span, data.Err)
	t.metrics.record(ctx, "batch", dur, data.Err)
	t.logging.log(ctx, "batch", "", dur, data.Err)
}

// --- ConnectTracer ---

func (t *Tracer) TraceConnectStart(ctx context.Context, _ pgx.TraceConnectStartData) context.Context {
	ctx, span := t.tracing.start(ctx, "connect", "connect")

	return context.WithValue(ctx, connectCtxKey{}, &traceData{span: span, start: time.Now(), op: "connect"})
}

func (t *Tracer) TraceConnectEnd(ctx context.Context, data pgx.TraceConnectEndData) {
	td, ok := ctx.Value(connectCtxKey{}).(*traceData)
	if !ok {
		return
	}

	dur := time.Since(td.start)
	t.tracing.end(td.span, data.Err)
	t.metrics.record(ctx, "connect", dur, data.Err)
	t.logging.log(ctx, "connect", "", dur, data.Err)
}

// --- PrepareTracer ---

func (t *Tracer) TracePrepareStart(ctx context.Context, _ *pgx.Conn, data pgx.TracePrepareStartData) context.Context {
	ctx, span := t.tracing.start(ctx, spanName("prepare", extractTableName(data.SQL)), "prepare")
	if t.includeStatement {
		span.SetAttributes(observability.String("db.statement", data.SQL))
	}

	return context.WithValue(ctx, prepareCtxKey{}, &traceData{span: span, start: time.Now(), sql: t.statement(data.SQL), op: "prepare"})
}

func (t *Tracer) TracePrepareEnd(ctx context.Context, _ *pgx.Conn, data pgx.TracePrepareEndData) {
	td, ok := ctx.Value(prepareCtxKey{}).(*traceData)
	if !ok {
		return
	}

	dur := time.Since(td.start)
	t.tracing.end(td.span, data.Err)
	t.metrics.record(ctx, "prepare", dur, data.Err)
	t.logging.log(ctx, "prepare", td.sql, dur, data.Err)
}

// --- CopyFromTracer ---

func (t *Tracer) TraceCopyFromStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceCopyFromStartData) context.Context {
	tableName := strings.Join(data.TableName, ".")
	ctx, span := t.tracing.start(ctx, spanName("copy_from", tableName), "copy_from")
	if t.includeStatement {
		span.SetAttributes(observability.String("db.statement", tableName))
	}

	return context.WithValue(ctx, copyFromCtxKey{}, &traceData{span: span, start: time.Now(), sql: t.statement(tableName), op: "copy_from"})
}

func (t *Tracer) TraceCopyFromEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceCopyFromEndData) {
	td, ok := ctx.Value(copyFromCtxKey{}).(*traceData)
	if !ok {
		return
	}

	dur := time.Since(td.start)
	t.tracing.end(td.span, data.Err)
	t.metrics.record(ctx, "copy_from", dur, data.Err)
	t.logging.log(ctx, "copy_from", td.sql, dur, data.Err)
}

// extractOperation returns the first word of SQL lowercased (e.g. "select", "insert").
// Returns "query" for empty input.
func extractOperation(sql string) string {
	sql = strings.TrimLeft(sql, " \t\n\r")
	if sql == "" {
		return "query"
	}

	end := strings.IndexAny(sql, " \t\n\r")
	if end == -1 {
		return strings.ToLower(sql)
	}

	return strings.ToLower(sql[:end])
}

// extractTableName extracts the main table name from a SQL statement.
// Returns empty string if the table cannot be determined.
func extractTableName(sql string) string {
	upper := strings.ToUpper(strings.TrimSpace(sql))
	if upper == "" {
		return ""
	}

	// UPDATE table_name SET ...
	if strings.HasPrefix(upper, "UPDATE ") {
		return firstIdentifier(sql[7:]) // len("UPDATE ") == 7
	}

	// SELECT ... FROM table, DELETE FROM table, INSERT INTO table, JOIN table
	for _, kw := range []string{" FROM ", " INTO ", " TABLE ", " JOIN "} {
		idx := strings.Index(upper, kw)
		if idx >= 0 {
			return firstIdentifier(sql[idx+len(kw):])
		}
	}

	return ""
}

// firstIdentifier returns the first SQL identifier from the string, lowercased.
// Skips subqueries (leading parenthesis) and strips quotes.
func firstIdentifier(s string) string {
	s = strings.TrimSpace(s)
	if s == "" || s[0] == '(' {
		return ""
	}

	end := strings.IndexAny(s, " \t\n\r,;()")
	if end == -1 {
		end = len(s)
	}

	name := s[:end]
	name = strings.Trim(name, `"'`+"`")
	if name == "" {
		return ""
	}

	return strings.ToLower(name)
}

// spanName builds a span name from operation and table: "select users".
// Falls back to just operation if table is empty.
func spanName(op, table string) string {
	if table == "" {
		return op
	}

	return op + " " + table
}
