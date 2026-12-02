package observabilityhttp

import (
	"fmt"
	"net/http"
	"runtime/debug"

	"github.com/TraumTech/stapel-go/observability"
)

type RecoveryMiddleware struct {
	logger observability.Logger
	panics observability.Counter
}

// controllerName — значение лейбла controller в счётчике паник контроллеров.
const controllerName = "http"

// NewRecoveryMiddleware создаёт recovery middleware.
func NewRecoveryMiddleware(obs observability.Observer) *RecoveryMiddleware {
	return &RecoveryMiddleware{
		logger: obs,
		panics: observability.NewControllerPanicsCounter(obs),
	}
}

// Handler возвращает http.Handler, перехватывающий паники обработчика.
func (m *RecoveryMiddleware) Handler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ww := newWrappedResponseWriter(w)
		defer func() {
			p := recover()
			if p == nil {
				return
			}
			// http.ErrAbortHandler — не ошибка, а намеренное прерывание: net/http
			// гасит её сам (в т.ч. без стек-трейса в логе сервера). Пробрасываем.
			if p == http.ErrAbortHandler {
				panic(p)
			}

			m.logger.Error(r.Context(), "http handler panic recovered",
				observability.String("http.method", r.Method),
				observability.String("http.path", r.URL.Path),
				observability.String("http.route", requestRoute(r)),
				observability.String("panic", fmt.Sprintf("%v", p)),
				observability.String("stack", string(debug.Stack())),
			)
			observability.RecordControllerPanic(r.Context(), m.panics, controllerName, requestRoute(r))

			// Статус-строку можно отдать, только если ответ ещё не начат: иначе
			// заголовки уже ушли клиенту и WriteHeader был бы no-op.
			if !ww.written {
				ww.WriteHeader(http.StatusInternalServerError)
			}
		}()

		next.ServeHTTP(ww, r)
	})
}
