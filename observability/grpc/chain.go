package observabilitygrpc

import (
	"context"

	"google.golang.org/grpc"
)

// chainUnary объединяет несколько серверных unary интерсепторов в один.
func chainUnary(interceptors ...grpc.UnaryServerInterceptor) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		cur := handler
		for i := len(interceptors) - 1; i >= 0; i-- {
			ic := interceptors[i]
			next := cur
			cur = func(ctx context.Context, req any) (any, error) {
				return ic(ctx, req, info, next)
			}
		}
		return cur(ctx, req)
	}
}

// chainStream объединяет несколько серверных stream интерсепторов в один.
func chainStream(interceptors ...grpc.StreamServerInterceptor) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		cur := handler
		for i := len(interceptors) - 1; i >= 0; i-- {
			ic := interceptors[i]
			next := cur
			cur = func(srv any, ss grpc.ServerStream) error {
				return ic(srv, ss, info, next)
			}
		}
		return cur(srv, ss)
	}
}

// chainUnaryClient объединяет несколько клиентских unary интерсепторов в один.
func chainUnaryClient(interceptors ...grpc.UnaryClientInterceptor) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		cur := invoker
		for i := len(interceptors) - 1; i >= 0; i-- {
			ic := interceptors[i]
			next := cur
			cur = func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, opts ...grpc.CallOption) error {
				return ic(ctx, method, req, reply, cc, next, opts...)
			}
		}
		return cur(ctx, method, req, reply, cc, opts...)
	}
}

// chainStreamClient объединяет несколько клиентских stream интерсепторов в один.
func chainStreamClient(interceptors ...grpc.StreamClientInterceptor) grpc.StreamClientInterceptor {
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		cur := streamer
		for i := len(interceptors) - 1; i >= 0; i-- {
			ic := interceptors[i]
			next := cur
			cur = func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, opts ...grpc.CallOption) (grpc.ClientStream, error) {
				return ic(ctx, desc, cc, method, next, opts...)
			}
		}
		return cur(ctx, desc, cc, method, opts...)
	}
}
