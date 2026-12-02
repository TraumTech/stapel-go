package observabilitygrpc

import (
	"context"
	"os"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/status"

	"github.com/TraumTech/stapel-go/observability"
)

// EnvSuccessLogLevel — переменная окружения для уровня логирования успешных gRPC запросов.
// Допустимые значения: DEBUG, INFO, WARN, ERROR. По умолчанию DEBUG.
const EnvSuccessLogLevel = "OBSERVABILITY_GRPC_SUCCESS_LOG_LEVEL"

// LoggingInterceptor предоставляет gRPC интерсепторы для структурированного логирования.
type LoggingInterceptor struct {
	logger       observability.Logger
	successLevel observability.Level
}

// NewLoggingInterceptor создаёт logging интерсептор.
// Уровень логирования успешных запросов: опция > OBSERVABILITY_GRPC_SUCCESS_LOG_LEVEL > DEBUG.
func NewLoggingInterceptor(logger observability.Logger, opts ...Option) *LoggingInterceptor {
	cfg := newConfig(opts...)
	return &LoggingInterceptor{
		logger:       logger,
		successLevel: cfg.successLevel,
	}
}

func successLogLevelFromEnv() observability.Level {
	var level observability.Level
	if err := level.UnmarshalText([]byte(os.Getenv(EnvSuccessLogLevel))); err != nil {
		return observability.LevelDebug
	}
	return level
}

// UnaryServerInterceptor возвращает grpc.UnaryServerInterceptor, логирующий запросы.
func (i *LoggingInterceptor) UnaryServerInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		start := time.Now()
		resp, err := handler(ctx, req)
		duration := time.Since(start)
		code := status.Code(err)

		fields := []observability.Field{
			observability.String("grpc.method", info.FullMethod),
			observability.String("grpc.code", code.String()),
			observability.Duration("grpc.duration", duration),
		}

		if err != nil {
			i.logger.Error(ctx, "grpc server request failed", append(fields, observability.Err(err))...)
		} else {
			i.logger.Log(ctx, i.successLevel, "grpc server request completed", fields...)
		}

		return resp, err
	}
}

// StreamServerInterceptor возвращает grpc.StreamServerInterceptor, логирующий стримы.
func (i *LoggingInterceptor) StreamServerInterceptor() grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		start := time.Now()
		err := handler(srv, ss)
		duration := time.Since(start)
		code := status.Code(err)

		fields := []observability.Field{
			observability.String("grpc.method", info.FullMethod),
			observability.String("grpc.code", code.String()),
			observability.Duration("grpc.duration", duration),
		}

		if err != nil {
			i.logger.Error(ss.Context(), "grpc server stream failed", append(fields, observability.Err(err))...)
		} else {
			i.logger.Log(ss.Context(), i.successLevel, "grpc server stream completed", fields...)
		}

		return err
	}
}

// UnaryClientInterceptor возвращает grpc.UnaryClientInterceptor, логирующий запросы.
func (i *LoggingInterceptor) UnaryClientInterceptor() grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		start := time.Now()
		err := invoker(ctx, method, req, reply, cc, opts...)
		duration := time.Since(start)
		code := status.Code(err)

		fields := []observability.Field{
			observability.String("grpc.method", method),
			observability.String("grpc.code", code.String()),
			observability.Duration("grpc.duration", duration),
		}

		if err != nil {
			i.logger.Error(ctx, "grpc client request failed", append(fields, observability.Err(err))...)
		} else {
			i.logger.Log(ctx, i.successLevel, "grpc client request completed", fields...)
		}

		return err
	}
}

// StreamClientInterceptor возвращает grpc.StreamClientInterceptor, логирующий стримы.
func (i *LoggingInterceptor) StreamClientInterceptor() grpc.StreamClientInterceptor {
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		start := time.Now()
		cs, err := streamer(ctx, desc, cc, method, opts...)
		duration := time.Since(start)
		code := status.Code(err)

		fields := []observability.Field{
			observability.String("grpc.method", method),
			observability.String("grpc.code", code.String()),
			observability.Duration("grpc.duration", duration),
		}

		if err != nil {
			i.logger.Error(ctx, "grpc client stream failed", append(fields, observability.Err(err))...)
		} else {
			i.logger.Log(ctx, i.successLevel, "grpc client stream opened", fields...)
		}

		return cs, err
	}
}
