package observabilitygrpc

import (
	"context"
	"fmt"
	"runtime/debug"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/TraumTech/stapel-go/observability"
)

// RecoveryInterceptor перехватывает паники в серверных обработчиках gRPC:
// логирует их со стек-трейсом и превращает в ошибку codes.Internal.
//
// В цепочке стоит внутренним (ближайшим к обработчику) звеном, поэтому паника
// успевает стать обычной ошибкой до того, как её увидят tracing/logging/metrics —
// и они фиксируют сбой как grpc.code=Internal в спане, логе и метрике (иначе
// паника пролетела бы мимо них, т.к. они записывают исход уже после возврата
// обработчика).
//
// Только серверная сторона: панику порождает обработчик приложения. Клиентские
// invoker/streamer — это код gRPC, паники в нём не перехватываются.
type RecoveryInterceptor struct {
	logger observability.Logger
	panics observability.Counter
}

// controllerName — значение лейбла controller в счётчике паник контроллеров.
const controllerName = "grpc"

// NewRecoveryInterceptor создаёт recovery интерсептор.
func NewRecoveryInterceptor(obs observability.Observer) *RecoveryInterceptor {
	return &RecoveryInterceptor{
		logger: obs,
		panics: observability.NewControllerPanicsCounter(obs),
	}
}

// UnaryServerInterceptor возвращает grpc.UnaryServerInterceptor, перехватывающий
// паники обработчика.
func (i *RecoveryInterceptor) UnaryServerInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		defer func() {
			if p := recover(); p != nil {
				err = i.handlePanic(ctx, info.FullMethod, p)
			}
		}()
		return handler(ctx, req)
	}
}

// StreamServerInterceptor возвращает grpc.StreamServerInterceptor, перехватывающий
// паники обработчика.
func (i *RecoveryInterceptor) StreamServerInterceptor() grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) (err error) {
		defer func() {
			if p := recover(); p != nil {
				err = i.handlePanic(ss.Context(), info.FullMethod, p)
			}
		}()
		return handler(srv, ss)
	}
}

// handlePanic логирует панику со стек-трейсом и возвращает обобщённую ошибку
// codes.Internal. Детали паники (значение и стек) остаются только в логе — клиенту
// они не раскрываются, чтобы не утекали внутренности сервиса.
func (i *RecoveryInterceptor) handlePanic(ctx context.Context, method string, p any) error {
	i.logger.Error(ctx, "grpc handler panic recovered",
		observability.String("grpc.method", method),
		observability.String("panic", fmt.Sprintf("%v", p)),
		observability.String("stack", string(debug.Stack())),
	)
	observability.RecordControllerPanic(ctx, i.panics, controllerName, method)
	return status.Error(codes.Internal, "internal server error")
}
