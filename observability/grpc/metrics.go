package observabilitygrpc

import (
	"context"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/status"

	"github.com/TraumTech/stapel-go/observability"
)

var defaultBuckets = []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

// MetricsInterceptor предоставляет gRPC интерсепторы для сбора метрик запросов.
type MetricsInterceptor struct {
	serverHandled  observability.Counter
	serverDuration observability.Histogram
	clientHandled  observability.Counter
	clientDuration observability.Histogram
}

// NewMetricsInterceptor создаёт metrics интерсептор и регистрирует все метрики.
func NewMetricsInterceptor(metrics observability.Metrics) *MetricsInterceptor {
	labels := observability.WithLabels("grpc_method", "grpc_code")
	return &MetricsInterceptor{
		serverHandled: metrics.Counter("grpc_server_handled_total",
			observability.WithHelp("Общее количество обработанных gRPC серверных запросов"),
			labels,
		),
		serverDuration: metrics.Histogram("grpc_server_handling_seconds",
			observability.WithHelp("Длительность обработки gRPC серверных запросов в секундах"),
			labels,
			observability.WithBuckets(defaultBuckets),
		),
		clientHandled: metrics.Counter("grpc_client_handled_total",
			observability.WithHelp("Общее количество обработанных gRPC клиентских запросов"),
			labels,
		),
		clientDuration: metrics.Histogram("grpc_client_handling_seconds",
			observability.WithHelp("Длительность обработки gRPC клиентских запросов в секундах"),
			labels,
			observability.WithBuckets(defaultBuckets),
		),
	}
}

// UnaryServerInterceptor возвращает grpc.UnaryServerInterceptor, записывающий метрики.
func (i *MetricsInterceptor) UnaryServerInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		start := time.Now()
		resp, err := handler(ctx, req)
		attrs := methodAttrs(info.FullMethod, err)

		i.serverHandled.Inc(ctx, attrs...)
		i.serverDuration.Observe(ctx, time.Since(start).Seconds(), attrs...)

		return resp, err
	}
}

// StreamServerInterceptor возвращает grpc.StreamServerInterceptor, записывающий метрики.
func (i *MetricsInterceptor) StreamServerInterceptor() grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		start := time.Now()
		err := handler(srv, ss)
		attrs := methodAttrs(info.FullMethod, err)

		i.serverHandled.Inc(ss.Context(), attrs...)
		i.serverDuration.Observe(ss.Context(), time.Since(start).Seconds(), attrs...)

		return err
	}
}

// UnaryClientInterceptor возвращает grpc.UnaryClientInterceptor, записывающий метрики.
func (i *MetricsInterceptor) UnaryClientInterceptor() grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		start := time.Now()
		err := invoker(ctx, method, req, reply, cc, opts...)
		attrs := methodAttrs(method, err)

		i.clientHandled.Inc(ctx, attrs...)
		i.clientDuration.Observe(ctx, time.Since(start).Seconds(), attrs...)

		return err
	}
}

// StreamClientInterceptor возвращает grpc.StreamClientInterceptor, записывающий метрики.
func (i *MetricsInterceptor) StreamClientInterceptor() grpc.StreamClientInterceptor {
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		start := time.Now()
		cs, err := streamer(ctx, desc, cc, method, opts...)
		attrs := methodAttrs(method, err)

		i.clientHandled.Inc(ctx, attrs...)
		i.clientDuration.Observe(ctx, time.Since(start).Seconds(), attrs...)

		return cs, err
	}
}

func methodAttrs(method string, err error) []observability.KeyValue {
	return []observability.KeyValue{
		{Key: "grpc_method", Value: method},
		{Key: "grpc_code", Value: status.Code(err).String()},
	}
}
