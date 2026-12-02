package observabilitygrpc

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/status"

	"github.com/TraumTech/stapel-go/observability"
)

// TracingInterceptor предоставляет gRPC интерсепторы для распределённой трассировки.
type TracingInterceptor struct {
	tracer observability.Tracer
}

// NewTracingInterceptor создаёт tracing интерсептор.
func NewTracingInterceptor(tracer observability.Tracer) *TracingInterceptor {
	return &TracingInterceptor{tracer: tracer}
}

// UnaryServerInterceptor возвращает grpc.UnaryServerInterceptor, создающий спаны.
func (i *TracingInterceptor) UnaryServerInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		ctx = extractTraceContext(ctx)
		ctx, span := i.tracer.Start(ctx, "grpc "+info.FullMethod, observability.WithSpanKind(observability.SpanKindServer))
		defer span.End()

		resp, err := handler(ctx, req)
		setSpanStatus(span, err)

		return resp, err
	}
}

// StreamServerInterceptor возвращает grpc.StreamServerInterceptor, создающий спаны.
func (i *TracingInterceptor) StreamServerInterceptor() grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		ctx := extractTraceContext(ss.Context())
		ctx, span := i.tracer.Start(ctx, "grpc "+info.FullMethod, observability.WithSpanKind(observability.SpanKindServer))
		defer span.End()

		err := handler(srv, &wrappedServerStream{ServerStream: ss, ctx: ctx})
		setSpanStatus(span, err)

		return err
	}
}

// UnaryClientInterceptor возвращает grpc.UnaryClientInterceptor, создающий спаны.
func (i *TracingInterceptor) UnaryClientInterceptor() grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		ctx, span := i.tracer.Start(ctx, "grpc "+method, observability.WithSpanKind(observability.SpanKindClient))
		defer span.End()

		ctx = injectTraceContext(ctx)
		err := invoker(ctx, method, req, reply, cc, opts...)
		setSpanStatus(span, err)

		return err
	}
}

// StreamClientInterceptor возвращает grpc.StreamClientInterceptor, создающий спаны.
func (i *TracingInterceptor) StreamClientInterceptor() grpc.StreamClientInterceptor {
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		ctx, span := i.tracer.Start(ctx, "grpc "+method, observability.WithSpanKind(observability.SpanKindClient))
		defer span.End()

		ctx = injectTraceContext(ctx)
		cs, err := streamer(ctx, desc, cc, method, opts...)
		setSpanStatus(span, err)

		return cs, err
	}
}

func setSpanStatus(span observability.Span, err error) {
	if err != nil {
		span.RecordError(err)
		span.SetAttributes(observability.String("grpc.code", status.Code(err).String()))
		span.SetStatus(observability.SpanStatusError, err.Error())
	} else {
		span.SetStatus(observability.SpanStatusOK, "")
	}
}

// wrappedServerStream переопределяет Context() для пропагации контекста спана.
type wrappedServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (w *wrappedServerStream) Context() context.Context {
	return w.ctx
}
