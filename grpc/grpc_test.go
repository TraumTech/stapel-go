package stapelgrpc

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"
	"pgregory.net/rapid"

	"github.com/TraumTech/stapel-go"
	"github.com/TraumTech/stapel-go/observability/apitest"
)

const pingMethod = "/test.Ping/Ping"

// pingDesc — служебный сервис тестов: health-методы интерсептор пропускает.
var pingDesc = grpc.ServiceDesc{
	ServiceName: "test.Ping",
	HandlerType: (*any)(nil),
	Methods: []grpc.MethodDesc{{
		MethodName: "Ping",
		Handler: func(_ any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
			in := new(emptypb.Empty)
			if err := dec(in); err != nil {
				return nil, err
			}
			handler := func(context.Context, any) (any, error) { return &emptypb.Empty{}, nil }
			if interceptor == nil {
				return handler(ctx, in)
			}
			return interceptor(ctx, in, &grpc.UnaryServerInfo{FullMethod: pingMethod}, handler)
		},
	}},
}

func serve(t *testing.T, obs *apitest.Observer) string {
	t.Helper()
	srv := NewServer(obs)
	srv.RegisterService(&pingDesc, nil)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	return lis.Addr().String()
}

func check(t *testing.T, conn *grpc.ClientConn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, conn.Invoke(ctx, pingMethod, &emptypb.Empty{}, &emptypb.Empty{}))
}

func TestNewServer_ObservesIncomingCalls(t *testing.T) {
	serverObs := apitest.NewObserver()
	addr := serve(t, serverObs)

	conn, err := NewClient(apitest.NewObserver(), "billing", WithTarget(addr))
	require.NoError(t, err)
	defer conn.Close()
	check(t, conn)

	require.Len(t, serverObs.Tracer.Spans, 1, "входящий вызов виден в трассах")
	require.Contains(t, serverObs.Tracer.Spans[0].Name, "test.Ping/Ping")
	require.Len(t, serverObs.Logger.Entries, 1, "входящий вызов виден в логах")
}

func TestNewServer_UserInterceptorRunsInsideObservability(t *testing.T) {
	obs := apitest.NewObserver()
	var spansSeen int
	srv := NewServer(obs, grpc.ChainUnaryInterceptor(
		func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
			spansSeen = len(obs.Tracer.Spans)
			return handler(ctx, req)
		}))
	srv.RegisterService(&pingDesc, nil)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go srv.Serve(lis)
	defer srv.Stop()

	conn, err := NewClient(apitest.NewObserver(), "billing", WithTarget(lis.Addr().String()))
	require.NoError(t, err)
	defer conn.Close()
	check(t, conn)

	require.Equal(t, 1, spansSeen, "свой интерсептор выполняется уже внутри спана")
}

func TestNewClient_ResolvesNeighbourFromPlatformVariable(t *testing.T) {
	addr := serve(t, apitest.NewObserver())
	t.Setenv("BILLING_API_URL", "http://"+addr)
	clientObs := apitest.NewObserver()

	conn, err := NewClient(clientObs, "billing-api")
	require.NoError(t, err)
	defer conn.Close()
	check(t, conn)

	require.Len(t, clientObs.Tracer.Spans, 1, "исходящий вызов виден в трассах")
}

func TestNewClient_ResolvesNeighbourProcess(t *testing.T) {
	addr := serve(t, apitest.NewObserver())
	t.Setenv("BILLING_API_URL", "http://127.0.0.1:1")
	t.Setenv("BILLING_API_INTERNAL_URL", "http://"+addr)

	conn, err := NewClient(apitest.NewObserver(), "billing-api", WithProcess("internal"))
	require.NoError(t, err)
	defer conn.Close()

	check(t, conn)
}

func TestNewClient_MissingNeighbourIsNamed(t *testing.T) {
	_, err := NewClient(apitest.NewObserver(), "billing-api")

	var missing *stapel.MissingVariableError
	require.ErrorAs(t, err, &missing)
	require.Equal(t, "BILLING_API_URL", missing.Name)
}

func TestNewClient_MalformedAddressNamesVariable(t *testing.T) {
	t.Setenv("BILLING_API_URL", "billing:9090")

	_, err := NewClient(apitest.NewObserver(), "billing-api")

	require.ErrorContains(t, err, "BILLING_API_URL")
}

// Адрес платформы любого вида «схема://хост:порт[/путь]» даёт цель «хост:порт».
func TestTargetFromURL_Properties(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		scheme := rapid.SampledFrom([]string{"http", "https"}).Draw(t, "scheme")
		host := rapid.StringMatching(`[a-z][a-z0-9-]{0,10}(\.[a-z][a-z0-9-]{0,10}){0,4}`).Draw(t, "host")
		port := rapid.IntRange(1, 65535).Draw(t, "port")
		path := rapid.SampledFrom([]string{"", "/", "/api"}).Draw(t, "path")
		want := fmt.Sprintf("%s:%d", host, port)

		got, err := targetFromURL("X_URL", scheme+"://"+want+path)

		require.NoError(t, err)
		require.Equal(t, want, got)
	})
}
