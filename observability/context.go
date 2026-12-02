package observability

import "context"

// TraceContextExtractor извлекает trace_id и span_id из контекста.
type TraceContextExtractor func(ctx context.Context) (traceID, spanID string)
