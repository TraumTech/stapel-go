package observabilityhttp

import (
	"bufio"
	"net"
	"net/http"
)

// wrappedResponseWriter перехватывает WriteHeader для записи HTTP status code.
// По умолчанию status code равен 200, если WriteHeader не был вызван.
//
// Опциональные интерфейсы http.Flusher, http.Pusher и Hijacker проксируются
// к исходному ResponseWriter, чтобы за middleware продолжали работать
// SSE/стриминг, HTTP/2 push и websockets. Unwrap позволяет
// http.ResponseController добираться до исходного writer'а.
type wrappedResponseWriter struct {
	http.ResponseWriter
	statusCode int
	written    bool
}

// newWrappedResponseWriter оборачивает ResponseWriter. Если writer уже обёрнут
// (несколько middleware в цепочке), возвращается существующая обёртка — статус
// и флаг записи общие для всей цепочки.
func newWrappedResponseWriter(w http.ResponseWriter) *wrappedResponseWriter {
	if ww, ok := w.(*wrappedResponseWriter); ok {
		return ww
	}
	return &wrappedResponseWriter{ResponseWriter: w, statusCode: http.StatusOK}
}

func (w *wrappedResponseWriter) WriteHeader(code int) {
	if !w.written {
		w.statusCode = code
		w.written = true
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *wrappedResponseWriter) Write(b []byte) (int, error) {
	if !w.written {
		w.written = true
	}
	return w.ResponseWriter.Write(b)
}

// Unwrap возвращает исходный ResponseWriter для http.ResponseController.
func (w *wrappedResponseWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

// Flush реализует http.Flusher. Если исходный writer не поддерживает flush,
// вызов игнорируется.
func (w *wrappedResponseWriter) Flush() {
	// Flush отправляет заголовки (со статусом 200, если WriteHeader не вызывался).
	w.written = true
	_ = http.NewResponseController(w.ResponseWriter).Flush()
}

// Hijack реализует http.Hijacker. Возвращает http.ErrNotSupported, если
// исходный writer не поддерживает hijack.
func (w *wrappedResponseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, rw, err := http.NewResponseController(w.ResponseWriter).Hijack()
	if err == nil {
		// Соединение перехвачено: писать в ResponseWriter больше нельзя.
		w.written = true
	}
	return conn, rw, err
}

// Push реализует http.Pusher (HTTP/2 server push).
func (w *wrappedResponseWriter) Push(target string, opts *http.PushOptions) error {
	if p, ok := w.ResponseWriter.(http.Pusher); ok {
		return p.Push(target, opts)
	}
	return http.ErrNotSupported
}
