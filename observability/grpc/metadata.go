package observabilitygrpc

import (
	"context"

	"google.golang.org/grpc"

	"github.com/TraumTech/stapel-go/observability"
)

// requestEnricher применяет глобальные observability.ContextEnricher'ы к
// контексту входящего вызова (request-scoped состояние SDK-модулей, например
// per-request Sentry Hub).
type requestEnricher struct{}

// newRequestEnricher создаёт enricher-интерсептор.
func newRequestEnricher() *requestEnricher {
	return &requestEnricher{}
}

// UnaryServerInterceptor возвращает grpc.UnaryServerInterceptor, обогащающий контекст.
func (requestEnricher) UnaryServerInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		return handler(observability.EnrichRequestContext(ctx), req)
	}
}

// StreamServerInterceptor возвращает grpc.StreamServerInterceptor, обогащающий контекст.
func (requestEnricher) StreamServerInterceptor() grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		ctx := observability.EnrichRequestContext(ss.Context())
		return handler(srv, &wrappedServerStream{ServerStream: ss, ctx: ctx})
	}
}
