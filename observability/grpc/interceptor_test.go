package observabilitygrpc

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	"github.com/TraumTech/stapel-go/observability"
	"github.com/TraumTech/stapel-go/observability/apitest"
)

func newTestInterceptor() (*Interceptor, *apitest.Logger, *apitest.Metrics, *apitest.Tracer) {
	logger := &apitest.Logger{}
	metrics := apitest.NewMetrics()
	tracer := &apitest.Tracer{}
	obs := observability.New("test", "test", logger, metrics, tracer)
	return NewInterceptor(obs), logger, metrics, tracer
}

// --- mock ServerStream ---

type mockServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (m *mockServerStream) Context() context.Context { return m.ctx }

// --- mock ClientStream ---

type mockClientStream struct {
	grpc.ClientStream
}

// ===================== Unary Server =====================

func TestUnaryServer_Success(t *testing.T) {
	interceptor, logger, metrics, tracer := newTestInterceptor()

	handler := func(ctx context.Context, req any) (any, error) {
		return "ok", nil
	}
	info := &grpc.UnaryServerInfo{FullMethod: "/pkg.Service/GetUser"}

	resp, err := interceptor.UnaryServerInterceptor()(context.Background(), "req", info, handler)

	require.NoError(t, err)
	assert.Equal(t, "ok", resp)

	// Logger
	require.Len(t, logger.Entries, 1)
	assert.Equal(t, "debug", logger.Entries[0].Level)
	assert.Equal(t, "grpc server request completed", logger.Entries[0].Msg)
	assertLogField(t, logger.Entries[0].Fields, "grpc.method", "/pkg.Service/GetUser")
	assertLogField(t, logger.Entries[0].Fields, "grpc.code", "OK")
	assertLogFieldExists(t, logger.Entries[0].Fields, "grpc.duration")

	// Tracer
	require.Len(t, tracer.Spans, 1)
	span := tracer.Spans[0]
	assert.Equal(t, "grpc /pkg.Service/GetUser", span.Name)
	assert.Equal(t, observability.SpanKindServer, span.Kind)
	assert.Equal(t, observability.SpanStatusOK, span.Status)
	assert.Empty(t, span.Errors)
	assert.True(t, span.Ended)

	// Metrics: только server, не client
	counter := metrics.Counters["grpc_server_handled_total"]
	require.NotNil(t, counter)
	require.Len(t, counter.Calls, 1)
	assertAttr(t, counter.Calls[0].Attrs, "grpc_method", "/pkg.Service/GetUser")
	assertAttr(t, counter.Calls[0].Attrs, "grpc_code", "OK")

	histogram := metrics.Histograms["grpc_server_handling_seconds"]
	require.NotNil(t, histogram)
	require.Len(t, histogram.Calls, 1)

	// Client метрики не должны быть затронуты
	assert.Empty(t, metrics.Counters["grpc_client_handled_total"].Calls)
	assert.Empty(t, metrics.Histograms["grpc_client_handling_seconds"].Calls)
}

func TestUnaryServer_Error(t *testing.T) {
	interceptor, logger, metrics, tracer := newTestInterceptor()

	rpcErr := grpcstatus.Error(codes.NotFound, "user not found")
	handler := func(ctx context.Context, req any) (any, error) {
		return nil, rpcErr
	}
	info := &grpc.UnaryServerInfo{FullMethod: "/pkg.Service/GetUser"}

	resp, err := interceptor.UnaryServerInterceptor()(context.Background(), "req", info, handler)

	require.Error(t, err)
	assert.Nil(t, resp)

	// Logger
	require.Len(t, logger.Entries, 1)
	assert.Equal(t, "error", logger.Entries[0].Level)
	assert.Equal(t, "grpc server request failed", logger.Entries[0].Msg)
	assertLogField(t, logger.Entries[0].Fields, "grpc.code", "NotFound")
	assertLogFieldExists(t, logger.Entries[0].Fields, "error")

	// Tracer: span Error + grpc.code атрибут
	span := tracer.Spans[0]
	assert.Equal(t, observability.SpanStatusError, span.Status)
	require.Len(t, span.Errors, 1)
	assert.Equal(t, "NotFound", span.Attributes["grpc.code"])
	assert.True(t, span.Ended)

	// Metrics
	assertAttr(t, metrics.Counters["grpc_server_handled_total"].Calls[0].Attrs, "grpc_code", "NotFound")
}

func TestUnaryServer_DeadlineExceeded(t *testing.T) {
	interceptor, logger, metrics, tracer := newTestInterceptor()

	rpcErr := grpcstatus.Error(codes.DeadlineExceeded, "timeout")
	handler := func(ctx context.Context, req any) (any, error) {
		return nil, rpcErr
	}
	info := &grpc.UnaryServerInfo{FullMethod: "/pkg.Service/SlowMethod"}

	_, err := interceptor.UnaryServerInterceptor()(context.Background(), nil, info, handler)

	require.Error(t, err)

	assert.Equal(t, "error", logger.Entries[0].Level)
	assertLogField(t, logger.Entries[0].Fields, "grpc.code", "DeadlineExceeded")

	assert.Equal(t, "DeadlineExceeded", tracer.Spans[0].Attributes["grpc.code"])

	assertAttr(t, metrics.Counters["grpc_server_handled_total"].Calls[0].Attrs, "grpc_code", "DeadlineExceeded")
}

// ===================== Recovery =====================

func TestUnaryServer_Panic_Recovered(t *testing.T) {
	interceptor, logger, metrics, tracer := newTestInterceptor()

	handler := func(ctx context.Context, req any) (any, error) {
		panic("boom")
	}
	info := &grpc.UnaryServerInfo{FullMethod: "/pkg.Service/GetUser"}

	var (
		resp any
		err  error
	)
	require.NotPanics(t, func() {
		resp, err = interceptor.UnaryServerInterceptor()(context.Background(), "req", info, handler)
	})

	// Паника превращена в codes.Internal без утечки деталей клиенту.
	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Equal(t, codes.Internal, grpcstatus.Code(err))
	assert.Equal(t, "internal server error", grpcstatus.Convert(err).Message())

	// Recovery залогировал панику со стек-трейсом...
	require.NotEmpty(t, logger.Entries)
	panicEntry := logger.Entries[0]
	assert.Equal(t, "error", panicEntry.Level)
	assert.Equal(t, "grpc handler panic recovered", panicEntry.Msg)
	assertLogField(t, panicEntry.Fields, "panic", "boom")
	assertLogFieldExists(t, panicEntry.Fields, "stack")

	// ...а logging-слой увидел Internal как обычный сбой запроса.
	require.Len(t, logger.Entries, 2)
	assert.Equal(t, "grpc server request failed", logger.Entries[1].Msg)
	assertLogField(t, logger.Entries[1].Fields, "grpc.code", "Internal")

	// Tracer: спан завершён со статусом error и кодом Internal.
	require.Len(t, tracer.Spans, 1)
	span := tracer.Spans[0]
	assert.Equal(t, observability.SpanStatusError, span.Status)
	assert.Equal(t, "Internal", span.Attributes["grpc.code"])
	assert.True(t, span.Ended)

	// Metrics: код Internal зафиксирован.
	assertAttr(t, metrics.Counters["grpc_server_handled_total"].Calls[0].Attrs, "grpc_code", "Internal")
	require.Len(t, metrics.Histograms["grpc_server_handling_seconds"].Calls, 1)

	// Metrics: отдельный счётчик паник с controller=grpc и method.
	panicCalls := metrics.Counters["controller_panics_recovered_total"].Calls
	require.Len(t, panicCalls, 1)
	assertAttr(t, panicCalls[0].Attrs, "controller", "grpc")
	assertAttr(t, panicCalls[0].Attrs, "method", "/pkg.Service/GetUser")
}

func TestStreamServer_Panic_Recovered(t *testing.T) {
	interceptor, logger, metrics, tracer := newTestInterceptor()

	handler := func(srv any, stream grpc.ServerStream) error {
		panic("stream boom")
	}
	info := &grpc.StreamServerInfo{FullMethod: "/pkg.Service/ListOrders"}
	ss := &mockServerStream{ctx: context.Background()}

	var err error
	require.NotPanics(t, func() {
		err = interceptor.StreamServerInterceptor()(nil, ss, info, handler)
	})

	require.Error(t, err)
	assert.Equal(t, codes.Internal, grpcstatus.Code(err))

	require.NotEmpty(t, logger.Entries)
	assert.Equal(t, "grpc handler panic recovered", logger.Entries[0].Msg)
	assertLogField(t, logger.Entries[0].Fields, "panic", "stream boom")
	assertLogFieldExists(t, logger.Entries[0].Fields, "stack")

	span := tracer.Spans[0]
	assert.Equal(t, observability.SpanStatusError, span.Status)
	assert.Equal(t, "Internal", span.Attributes["grpc.code"])
	assert.True(t, span.Ended)

	assertAttr(t, metrics.Counters["grpc_server_handled_total"].Calls[0].Attrs, "grpc_code", "Internal")

	panicCalls := metrics.Counters["controller_panics_recovered_total"].Calls
	require.Len(t, panicCalls, 1)
	assertAttr(t, panicCalls[0].Attrs, "controller", "grpc")
	assertAttr(t, panicCalls[0].Attrs, "method", "/pkg.Service/ListOrders")
}

func TestUnaryServer_Panic_Ignored_NotRecovered(t *testing.T) {
	interceptor, _, _, _ := newTestInterceptor()

	handler := func(ctx context.Context, req any) (any, error) {
		panic("health boom")
	}
	info := &grpc.UnaryServerInfo{FullMethod: "/grpc.health.v1.Health/Check"}

	// Игнорируемые методы минуют всю цепочку, включая recovery — паника проходит насквозь.
	assert.Panics(t, func() {
		_, _ = interceptor.UnaryServerInterceptor()(context.Background(), "req", info, handler)
	})
}

// ===================== Unary Client =====================

func TestUnaryClient_Success(t *testing.T) {
	interceptor, logger, metrics, tracer := newTestInterceptor()

	invoker := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, opts ...grpc.CallOption) error {
		return nil
	}

	err := interceptor.UnaryClientInterceptor()(context.Background(), "/pkg.Service/CreateOrder", nil, nil, nil, invoker)

	require.NoError(t, err)

	// Logger
	require.Len(t, logger.Entries, 1)
	assert.Equal(t, "debug", logger.Entries[0].Level)
	assert.Equal(t, "grpc client request completed", logger.Entries[0].Msg)
	assertLogField(t, logger.Entries[0].Fields, "grpc.method", "/pkg.Service/CreateOrder")
	assertLogField(t, logger.Entries[0].Fields, "grpc.code", "OK")

	// Tracer
	require.Len(t, tracer.Spans, 1)
	span := tracer.Spans[0]
	assert.Equal(t, "grpc /pkg.Service/CreateOrder", span.Name)
	assert.Equal(t, observability.SpanKindClient, span.Kind)
	assert.Equal(t, observability.SpanStatusOK, span.Status)
	assert.True(t, span.Ended)

	// Metrics: только client, не server
	counter := metrics.Counters["grpc_client_handled_total"]
	require.NotNil(t, counter)
	require.Len(t, counter.Calls, 1)
	assertAttr(t, counter.Calls[0].Attrs, "grpc_method", "/pkg.Service/CreateOrder")
	assertAttr(t, counter.Calls[0].Attrs, "grpc_code", "OK")

	assert.Empty(t, metrics.Counters["grpc_server_handled_total"].Calls)
}

func TestUnaryClient_Error(t *testing.T) {
	interceptor, logger, metrics, tracer := newTestInterceptor()

	rpcErr := grpcstatus.Error(codes.Unavailable, "service unavailable")
	invoker := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, opts ...grpc.CallOption) error {
		return rpcErr
	}

	err := interceptor.UnaryClientInterceptor()(context.Background(), "/pkg.Service/CreateOrder", nil, nil, nil, invoker)

	require.Error(t, err)

	// Logger
	assert.Equal(t, "error", logger.Entries[0].Level)
	assert.Equal(t, "grpc client request failed", logger.Entries[0].Msg)
	assertLogField(t, logger.Entries[0].Fields, "grpc.code", "Unavailable")

	// Tracer
	span := tracer.Spans[0]
	assert.Equal(t, observability.SpanStatusError, span.Status)
	require.Len(t, span.Errors, 1)
	assert.Equal(t, "Unavailable", span.Attributes["grpc.code"])

	// Metrics
	assertAttr(t, metrics.Counters["grpc_client_handled_total"].Calls[0].Attrs, "grpc_code", "Unavailable")
}

func TestUnaryClient_PermissionDenied(t *testing.T) {
	interceptor, _, metrics, tracer := newTestInterceptor()

	rpcErr := grpcstatus.Error(codes.PermissionDenied, "forbidden")
	invoker := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, opts ...grpc.CallOption) error {
		return rpcErr
	}

	err := interceptor.UnaryClientInterceptor()(context.Background(), "/pkg.Service/AdminAction", nil, nil, nil, invoker)

	require.Error(t, err)
	assert.Equal(t, "PermissionDenied", tracer.Spans[0].Attributes["grpc.code"])
	assertAttr(t, metrics.Counters["grpc_client_handled_total"].Calls[0].Attrs, "grpc_code", "PermissionDenied")
}

// ===================== Stream Server =====================

func TestStreamServer_Success(t *testing.T) {
	interceptor, logger, metrics, tracer := newTestInterceptor()

	handler := func(srv any, stream grpc.ServerStream) error {
		return nil
	}
	info := &grpc.StreamServerInfo{FullMethod: "/pkg.Service/ListOrders"}
	ss := &mockServerStream{ctx: context.Background()}

	err := interceptor.StreamServerInterceptor()(nil, ss, info, handler)

	require.NoError(t, err)

	// Logger
	require.Len(t, logger.Entries, 1)
	assert.Equal(t, "debug", logger.Entries[0].Level)
	assert.Equal(t, "grpc server stream completed", logger.Entries[0].Msg)
	assertLogField(t, logger.Entries[0].Fields, "grpc.method", "/pkg.Service/ListOrders")
	assertLogField(t, logger.Entries[0].Fields, "grpc.code", "OK")

	// Tracer
	require.Len(t, tracer.Spans, 1)
	span := tracer.Spans[0]
	assert.Equal(t, "grpc /pkg.Service/ListOrders", span.Name)
	assert.Equal(t, observability.SpanKindServer, span.Kind)
	assert.Equal(t, observability.SpanStatusOK, span.Status)
	assert.True(t, span.Ended)

	// Metrics: только server
	counter := metrics.Counters["grpc_server_handled_total"]
	require.NotNil(t, counter)
	require.Len(t, counter.Calls, 1)
	assertAttr(t, counter.Calls[0].Attrs, "grpc_method", "/pkg.Service/ListOrders")
	assertAttr(t, counter.Calls[0].Attrs, "grpc_code", "OK")
}

func TestStreamServer_Error(t *testing.T) {
	interceptor, logger, metrics, tracer := newTestInterceptor()

	rpcErr := grpcstatus.Error(codes.Internal, "internal error")
	handler := func(srv any, stream grpc.ServerStream) error {
		return rpcErr
	}
	info := &grpc.StreamServerInfo{FullMethod: "/pkg.Service/ListOrders"}
	ss := &mockServerStream{ctx: context.Background()}

	err := interceptor.StreamServerInterceptor()(nil, ss, info, handler)

	require.Error(t, err)

	// Logger
	assert.Equal(t, "error", logger.Entries[0].Level)
	assert.Equal(t, "grpc server stream failed", logger.Entries[0].Msg)
	assertLogField(t, logger.Entries[0].Fields, "grpc.code", "Internal")

	// Tracer
	span := tracer.Spans[0]
	assert.Equal(t, observability.SpanStatusError, span.Status)
	require.Len(t, span.Errors, 1)
	assert.Equal(t, "Internal", span.Attributes["grpc.code"])

	// Metrics
	assertAttr(t, metrics.Counters["grpc_server_handled_total"].Calls[0].Attrs, "grpc_code", "Internal")
}

// ===================== Stream Client =====================

func TestStreamClient_Success(t *testing.T) {
	interceptor, logger, metrics, tracer := newTestInterceptor()

	streamer := func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		return &mockClientStream{}, nil
	}

	cs, err := interceptor.StreamClientInterceptor()(context.Background(), &grpc.StreamDesc{}, nil, "/pkg.Service/Subscribe", streamer)

	require.NoError(t, err)
	assert.NotNil(t, cs)

	// Logger
	require.Len(t, logger.Entries, 1)
	assert.Equal(t, "debug", logger.Entries[0].Level)
	assert.Equal(t, "grpc client stream opened", logger.Entries[0].Msg)
	assertLogField(t, logger.Entries[0].Fields, "grpc.method", "/pkg.Service/Subscribe")
	assertLogField(t, logger.Entries[0].Fields, "grpc.code", "OK")

	// Tracer
	require.Len(t, tracer.Spans, 1)
	span := tracer.Spans[0]
	assert.Equal(t, "grpc /pkg.Service/Subscribe", span.Name)
	assert.Equal(t, observability.SpanKindClient, span.Kind)
	assert.Equal(t, observability.SpanStatusOK, span.Status)
	assert.True(t, span.Ended)

	// Metrics: только client
	counter := metrics.Counters["grpc_client_handled_total"]
	require.NotNil(t, counter)
	require.Len(t, counter.Calls, 1)
	assertAttr(t, counter.Calls[0].Attrs, "grpc_method", "/pkg.Service/Subscribe")

	histogram := metrics.Histograms["grpc_client_handling_seconds"]
	require.NotNil(t, histogram)
	require.Len(t, histogram.Calls, 1)
}

func TestStreamClient_Error(t *testing.T) {
	interceptor, logger, metrics, tracer := newTestInterceptor()

	rpcErr := grpcstatus.Error(codes.Unavailable, "connection refused")
	streamer := func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		return nil, rpcErr
	}

	cs, err := interceptor.StreamClientInterceptor()(context.Background(), &grpc.StreamDesc{}, nil, "/pkg.Service/Subscribe", streamer)

	require.Error(t, err)
	assert.Nil(t, cs)

	// Logger
	assert.Equal(t, "error", logger.Entries[0].Level)
	assert.Equal(t, "grpc client stream failed", logger.Entries[0].Msg)
	assertLogField(t, logger.Entries[0].Fields, "grpc.code", "Unavailable")

	// Tracer
	span := tracer.Spans[0]
	assert.Equal(t, observability.SpanStatusError, span.Status)
	require.Len(t, span.Errors, 1)
	assert.Equal(t, "Unavailable", span.Attributes["grpc.code"])

	// Metrics
	assertAttr(t, metrics.Counters["grpc_client_handled_total"].Calls[0].Attrs, "grpc_code", "Unavailable")
}

// ===================== Response passthrough =====================

func TestUnaryServer_ResponsePassthrough(t *testing.T) {
	interceptor, _, _, _ := newTestInterceptor()

	type response struct{ ID int }
	handler := func(ctx context.Context, req any) (any, error) {
		return &response{ID: 42}, nil
	}
	info := &grpc.UnaryServerInfo{FullMethod: "/pkg.Service/GetUser"}

	resp, err := interceptor.UnaryServerInterceptor()(context.Background(), nil, info, handler)

	require.NoError(t, err)
	assert.Equal(t, &response{ID: 42}, resp)
}

func TestUnaryServer_ErrorPassthrough(t *testing.T) {
	interceptor, _, _, _ := newTestInterceptor()

	rpcErr := grpcstatus.Error(codes.InvalidArgument, "bad request")
	handler := func(ctx context.Context, req any) (any, error) {
		return nil, rpcErr
	}
	info := &grpc.UnaryServerInfo{FullMethod: "/pkg.Service/GetUser"}

	_, err := interceptor.UnaryServerInterceptor()(context.Background(), nil, info, handler)

	// Ошибка должна пробрасываться без изменений
	assert.Equal(t, rpcErr, err)
}

func TestUnaryClient_ErrorPassthrough(t *testing.T) {
	interceptor, _, _, _ := newTestInterceptor()

	rpcErr := grpcstatus.Error(codes.AlreadyExists, "duplicate")
	invoker := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, opts ...grpc.CallOption) error {
		return rpcErr
	}

	err := interceptor.UnaryClientInterceptor()(context.Background(), "/pkg.Service/Create", nil, nil, nil, invoker)

	assert.Equal(t, rpcErr, err)
}

// ===================== helpers =====================

func assertAttr(t *testing.T, attrs []observability.KeyValue, key, want string) {
	t.Helper()
	for _, a := range attrs {
		if a.Key == key {
			assert.Equal(t, want, a.Value, "attr %s", key)
			return
		}
	}
	t.Errorf("attr %s not found in %v", key, attrs)
}

func assertLogField(t *testing.T, fields []observability.Field, key string, want any) {
	t.Helper()
	for _, f := range fields {
		if f.Key() == key {
			assert.Equal(t, want, f.Value(), "field %s", key)
			return
		}
	}
	t.Errorf("field %s not found", key)
}

func assertLogFieldExists(t *testing.T, fields []observability.Field, key string) {
	t.Helper()
	for _, f := range fields {
		if f.Key() == key {
			return
		}
	}
	t.Errorf("field %s not found", key)
}

// ===================== Ignore =====================

func newTestInterceptorOpts(opts ...Option) (*Interceptor, *apitest.Logger, *apitest.Metrics, *apitest.Tracer) {
	logger := &apitest.Logger{}
	metrics := apitest.NewMetrics()
	tracer := &apitest.Tracer{}
	obs := observability.New("test", "test", logger, metrics, tracer)
	return NewInterceptor(obs, opts...), logger, metrics, tracer
}

func invokeUnaryServer(i *Interceptor, method string) {
	handler := func(ctx context.Context, req any) (any, error) { return "ok", nil }
	info := &grpc.UnaryServerInfo{FullMethod: method}
	_, _ = i.UnaryServerInterceptor()(context.Background(), "req", info, handler)
}

func TestUnaryServer_Ignore_DefaultMethods(t *testing.T) {
	methods := []string{
		"/grpc.health.v1.Health/Check",
		"/grpc.health.v1.Health/Watch",
		"/grpc.reflection.v1.ServerReflection/ServerReflectionInfo",
		"/grpc.reflection.v1alpha.ServerReflection/ServerReflectionInfo",
	}
	for _, m := range methods {
		interceptor, logger, metrics, tracer := newTestInterceptor()
		invokeUnaryServer(interceptor, m)

		assert.Empty(t, logger.Entries, "method %s should not be logged", m)
		assert.Empty(t, tracer.Spans, "method %s should not be traced", m)
		assert.Empty(t, metrics.Counters["grpc_server_handled_total"].Calls, "method %s should not be metered", m)
	}
}

func TestUnaryServer_Ignore_NonIgnoredObserved(t *testing.T) {
	interceptor, logger, metrics, tracer := newTestInterceptor()
	invokeUnaryServer(interceptor, "/pkg.Service/GetUser")

	assert.Len(t, logger.Entries, 1)
	assert.Len(t, tracer.Spans, 1)
	require.NotNil(t, metrics.Counters["grpc_server_handled_total"])
	assert.Len(t, metrics.Counters["grpc_server_handled_total"].Calls, 1)
}

func TestUnaryServer_Ignore_CustomMethods_ReplacesDefaults(t *testing.T) {
	interceptor, logger, _, tracer := newTestInterceptorOpts(WithIgnoredMethods("/pkg.Service/Skip"))

	invokeUnaryServer(interceptor, "/pkg.Service/Skip")
	assert.Empty(t, logger.Entries)
	assert.Empty(t, tracer.Spans)

	// health больше не игнорируется (дефолт заменён)
	invokeUnaryServer(interceptor, "/grpc.health.v1.Health/Check")
	assert.Len(t, logger.Entries, 1)
	assert.Len(t, tracer.Spans, 1)
}

func TestUnaryServer_Ignore_Disabled(t *testing.T) {
	interceptor, logger, _, tracer := newTestInterceptorOpts(WithIgnoredMethods())

	invokeUnaryServer(interceptor, "/grpc.health.v1.Health/Check")
	assert.Len(t, logger.Entries, 1)
	assert.Len(t, tracer.Spans, 1)
}

func TestUnaryServer_Ignore_CustomFunc(t *testing.T) {
	interceptor, logger, _, _ := newTestInterceptorOpts(WithIgnoreFunc(func(m string) bool {
		return m == "/pkg.Service/Skip"
	}))

	invokeUnaryServer(interceptor, "/pkg.Service/Skip")
	assert.Empty(t, logger.Entries)

	invokeUnaryServer(interceptor, "/pkg.Service/GetUser")
	assert.Len(t, logger.Entries, 1)
}

func TestUnaryClient_Ignore_DefaultMethods(t *testing.T) {
	interceptor, logger, metrics, tracer := newTestInterceptor()

	invoker := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, opts ...grpc.CallOption) error {
		return nil
	}
	err := interceptor.UnaryClientInterceptor()(context.Background(), "/grpc.health.v1.Health/Check", "req", "reply", nil, invoker)

	require.NoError(t, err)
	assert.Empty(t, logger.Entries)
	assert.Empty(t, tracer.Spans)
	assert.Empty(t, metrics.Counters["grpc_client_handled_total"].Calls)
}

type enricherTestKey struct{}

func TestUnaryServer_AppliesContextEnrichers(t *testing.T) {
	observability.RegisterContextEnricher(func(ctx context.Context) context.Context {
		return context.WithValue(ctx, enricherTestKey{}, "enriched")
	})

	interceptor, _, _, _ := newTestInterceptor()

	var got any
	handler := func(ctx context.Context, req any) (any, error) {
		got = ctx.Value(enricherTestKey{})
		return nil, nil
	}

	_, err := interceptor.UnaryServerInterceptor()(
		context.Background(), nil,
		&grpc.UnaryServerInfo{FullMethod: "/svc/Method"}, handler,
	)
	require.NoError(t, err)
	assert.Equal(t, "enriched", got, "контекст обработчика должен пройти через ContextEnricher'ы")
}

func TestStreamServer_AppliesContextEnrichers(t *testing.T) {
	// Регистрация в TestUnaryServer_AppliesContextEnrichers глобальна,
	// но порядок тестов не гарантирован — регистрируем идемпотентный enricher ещё раз.
	observability.RegisterContextEnricher(func(ctx context.Context) context.Context {
		return context.WithValue(ctx, enricherTestKey{}, "enriched")
	})

	interceptor, _, _, _ := newTestInterceptor()

	var got any
	handler := func(srv any, ss grpc.ServerStream) error {
		got = ss.Context().Value(enricherTestKey{})
		return nil
	}

	err := interceptor.StreamServerInterceptor()(
		nil, &mockServerStream{ctx: context.Background()},
		&grpc.StreamServerInfo{FullMethod: "/svc/Stream"}, handler,
	)
	require.NoError(t, err)
	assert.Equal(t, "enriched", got)
}
