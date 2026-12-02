package observabilitygrpc

import (
	"context"

	"google.golang.org/grpc"

	"github.com/TraumTech/stapel-go/observability"
)

// Interceptor объединяет enrich, logging, metrics, tracing и recovery интерсепторы.
type Interceptor struct {
	enrich   *requestEnricher
	logging  *LoggingInterceptor
	metrics  *MetricsInterceptor
	tracing  *TracingInterceptor
	recovery *RecoveryInterceptor
	ignore   func(fullMethod string) bool
}

// NewInterceptor создаёт комбинированный интерсептор из Observer.
func NewInterceptor(obs observability.Observer, opts ...Option) *Interceptor {
	cfg := newConfig(opts...)
	return &Interceptor{
		enrich:   newRequestEnricher(),
		logging:  NewLoggingInterceptor(obs, opts...),
		metrics:  NewMetricsInterceptor(obs),
		tracing:  NewTracingInterceptor(obs),
		recovery: NewRecoveryInterceptor(obs),
		ignore:   cfg.ignore,
	}
}

// ignored сообщает, нужно ли пропустить наблюдение для метода.
func (i *Interceptor) ignored(fullMethod string) bool {
	return i.ignore != nil && i.ignore(fullMethod)
}

func (i *Interceptor) UnaryServerInterceptor() grpc.UnaryServerInterceptor {
	instrumented := chainUnary(
		i.enrich.UnaryServerInterceptor(),
		i.tracing.UnaryServerInterceptor(),
		i.logging.UnaryServerInterceptor(),
		i.metrics.UnaryServerInterceptor(),
		i.recovery.UnaryServerInterceptor(),
	)
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if i.ignored(info.FullMethod) {
			return handler(ctx, req)
		}
		return instrumented(ctx, req, info, handler)
	}
}

func (i *Interceptor) StreamServerInterceptor() grpc.StreamServerInterceptor {
	instrumented := chainStream(
		i.enrich.StreamServerInterceptor(),
		i.tracing.StreamServerInterceptor(),
		i.logging.StreamServerInterceptor(),
		i.metrics.StreamServerInterceptor(),
		i.recovery.StreamServerInterceptor(),
	)
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if i.ignored(info.FullMethod) {
			return handler(srv, ss)
		}
		return instrumented(srv, ss, info, handler)
	}
}

// UnaryClientInterceptor возвращает grpc.UnaryClientInterceptor с tracing, logging и metrics.
// Методы из списка игнорирования обрабатываются без наблюдения.
func (i *Interceptor) UnaryClientInterceptor() grpc.UnaryClientInterceptor {
	instrumented := chainUnaryClient(
		i.tracing.UnaryClientInterceptor(),
		i.logging.UnaryClientInterceptor(),
		i.metrics.UnaryClientInterceptor(),
	)
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if i.ignored(method) {
			return invoker(ctx, method, req, reply, cc, opts...)
		}
		return instrumented(ctx, method, req, reply, cc, invoker, opts...)
	}
}

// StreamClientInterceptor возвращает grpc.StreamClientInterceptor с tracing, logging и metrics.
// Методы из списка игнорирования обрабатываются без наблюдения.
func (i *Interceptor) StreamClientInterceptor() grpc.StreamClientInterceptor {
	instrumented := chainStreamClient(
		i.tracing.StreamClientInterceptor(),
		i.logging.StreamClientInterceptor(),
		i.metrics.StreamClientInterceptor(),
	)
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		if i.ignored(method) {
			return streamer(ctx, desc, cc, method, opts...)
		}
		return instrumented(ctx, desc, cc, method, streamer, opts...)
	}
}
