package observabilityhttp

import (
	"bufio"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestWrappedResponseWriter_ReusesExistingWrapper(t *testing.T) {
	rec := httptest.NewRecorder()
	ww1 := newWrappedResponseWriter(rec)
	ww2 := newWrappedResponseWriter(ww1)

	assert.Same(t, ww1, ww2, "повторное оборачивание должно возвращать существующую обёртку")

	ww2.WriteHeader(http.StatusTeapot)
	assert.Equal(t, http.StatusTeapot, ww1.statusCode, "статус общий для всей цепочки")
	assert.True(t, ww1.written)
}

func TestWrappedResponseWriter_FlushThroughMiddlewareChain(t *testing.T) {
	mw, _, _, _ := newTestMiddleware()

	flushed := false
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f, ok := w.(http.Flusher)
		require.True(t, ok, "ResponseWriter за middleware должен реализовывать http.Flusher")
		w.Write([]byte("chunk"))
		f.Flush()
		flushed = true
	})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/stream", nil)
	mw.Handler(inner).ServeHTTP(rec, req)

	assert.True(t, flushed)
	assert.True(t, rec.Flushed, "Flush должен дойти до исходного ResponseWriter")
}

func TestWrappedResponseWriter_FlushViaResponseController(t *testing.T) {
	mw, _, _, _ := newTestMiddleware()

	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.NoError(t, http.NewResponseController(w).Flush(),
			"ResponseController должен находить Flusher через Unwrap")
	})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/stream", nil)
	mw.Handler(inner).ServeHTTP(rec, req)

	assert.True(t, rec.Flushed)
}

func TestWrappedResponseWriter_HijackNotSupported(t *testing.T) {
	// httptest.ResponseRecorder не поддерживает hijack — ожидаем ошибку, не панику.
	ww := newWrappedResponseWriter(httptest.NewRecorder())
	_, _, err := ww.Hijack()
	assert.ErrorIs(t, err, http.ErrNotSupported)
	assert.False(t, ww.written, "неудачный hijack не должен помечать ответ начатым")
}

type hijackableRecorder struct {
	*httptest.ResponseRecorder
	conn net.Conn
}

func (h *hijackableRecorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return h.conn, bufio.NewReadWriter(bufio.NewReader(h.conn), bufio.NewWriter(h.conn)), nil
}

func TestWrappedResponseWriter_HijackThroughMiddlewareChain(t *testing.T) {
	mw, _, _, _ := newTestMiddleware()

	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()

	var hijackErr error
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hj, ok := w.(http.Hijacker)
		require.True(t, ok, "ResponseWriter за middleware должен реализовывать http.Hijacker")
		conn, _, err := hj.Hijack()
		hijackErr = err
		if conn != nil {
			conn.Close()
		}
	})

	rec := &hijackableRecorder{ResponseRecorder: httptest.NewRecorder(), conn: server}
	req := httptest.NewRequest(http.MethodGet, "/ws", nil)
	mw.Handler(inner).ServeHTTP(rec, req)

	assert.NoError(t, hijackErr, "hijack должен проксироваться к исходному writer'у")
}

func TestWrappedResponseWriter_PushNotSupported(t *testing.T) {
	ww := newWrappedResponseWriter(httptest.NewRecorder())
	err := ww.Push("/asset.css", nil)
	assert.True(t, errors.Is(err, http.ErrNotSupported))
}
