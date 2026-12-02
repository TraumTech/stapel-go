//go:build integration

package redis_test

import (
	"context"
	"net"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/TraumTech/stapel-go/observability"
	"github.com/TraumTech/stapel-go/observability/apitest"
	"github.com/TraumTech/stapel-go/observability/redis"
)

const redisImage = "redis:7-alpine"

// startRedis поднимает реальный Redis в контейнере и возвращает host:port.
// Используется generic-контейнер (а не testcontainers-модуль redis), чтобы не
// тянуть в модуль лишнюю зависимость с собственной версией testcontainers-core.
func startRedis(t *testing.T, ctx context.Context) string {
	t.Helper()

	req := testcontainers.ContainerRequest{
		Image:        redisImage,
		ExposedPorts: []string{"6379/tcp"},
		WaitingFor: wait.ForAll(
			wait.ForListeningPort("6379/tcp"),
			wait.ForLog("Ready to accept connections"),
		).WithStartupTimeout(60 * time.Second),
	}

	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: req,
		Started:          true,
	})
	require.NoError(t, err, "запуск Redis-контейнера")
	t.Cleanup(func() {
		if err := testcontainers.TerminateContainer(container); err != nil {
			t.Logf("terminate redis container: %v", err)
		}
	})

	host, err := container.Host(ctx)
	require.NoError(t, err, "host контейнера")
	port, err := container.MappedPort(ctx, "6379/tcp")
	require.NoError(t, err, "проброшенный порт")

	return net.JoinHostPort(host, port.Port())
}

func newObs() (*apitest.Logger, *apitest.Metrics, *apitest.Tracer, observability.Observer) {
	logger := &apitest.Logger{}
	metrics := apitest.NewMetrics()
	tracer := &apitest.Tracer{}
	obs := observability.New("integration", "test", logger, metrics, tracer)
	return logger, metrics, tracer, obs
}

// newClient собирает инструментированный go-redis клиент так же, как боевой
// infrastructure/redis.New: AddHook(NewHook). MinIdleConns=0 — чтобы dial
// происходил on-demand на первой команде и был детерминированно наблюдаем.
func newClient(t *testing.T, ctx context.Context, addr string, obs observability.Observer) *goredis.Client {
	t.Helper()

	client := goredis.NewClient(&goredis.Options{
		Addr:         addr,
		MinIdleConns: 0,
	})
	client.AddHook(observabilityredis.NewHook(obs))
	t.Cleanup(func() { _ = client.Close() })

	return client
}

// TestCommandsRoundTrip: реальные SET/GET через инструментированный клиент.
// Проверяет round-trip значения и что ProcessHook записал метрики, спаны и логи
// команд; redis.Nil (отсутствующий ключ) трактуется как успех.
func TestCommandsRoundTrip(t *testing.T) {
	ctx := context.Background()
	addr := startRedis(t, ctx)

	logger, metrics, tracer, obs := newObs()
	client := newClient(t, ctx, addr, obs)

	require.NoError(t, client.Set(ctx, "k", "v", 0).Err(), "SET")

	got, err := client.Get(ctx, "k").Result()
	require.NoError(t, err, "GET")
	assert.Equal(t, "v", got, "round-trip значения")

	_, err = client.Get(ctx, "missing").Result()
	require.ErrorIs(t, err, goredis.Nil, "GET отсутствующего ключа → redis.Nil")

	// Метрики команд: set/get со status=ok.
	requireCommand(t, metrics, "set", "ok")
	requireCommand(t, metrics, "get", "ok")
	require.NotNil(t, metrics.Histograms["redis_command_duration_seconds"])
	assert.NotEmpty(t, metrics.Histograms["redis_command_duration_seconds"].Calls)

	// Спаны команд: client-kind, db.operation проставлен, статус OK.
	assert.True(t, hasSpan(tracer, func(s *apitest.SpanRecord) bool {
		return s.Kind == observability.SpanKindClient &&
			s.Attributes["db.operation"] == "set" &&
			s.Status == observability.SpanStatusOK
	}), "span set OK")
	assert.True(t, hasSpan(tracer, func(s *apitest.SpanRecord) bool {
		return s.Attributes["db.operation"] == "get" && s.Status == observability.SpanStatusOK
	}), "span get OK")

	// redis.Nil (отсутствующий ключ) не должен логироваться как error.
	// Проверяем адресно по операциям get/set: go-redis v9.18 на init шлёт
	// `CLIENT MAINT_NOTIFICATIONS`, которую стандартный Redis отвергает — хук
	// логирует её как error (db.operation=client), но к командам под тестом это
	// не относится.
	for _, e := range logger.Entries {
		if e.Level != "error" {
			continue
		}
		op := fieldValue(e.Fields, "db.operation")
		assert.NotContains(t, []string{"get", "set"}, op,
			"команда %q под тестом не должна логироваться как error: %v", op, e.Fields)
	}
}

// TestDialInstrumented — главная проверка ради новой инструментации DialHook:
// реальная установка соединения порождает отдельную метрику и спан dial, а не
// сворачивается молча в длительность первой команды.
func TestDialInstrumented(t *testing.T) {
	ctx := context.Background()
	addr := startRedis(t, ctx)

	_, metrics, tracer, obs := newObs()
	client := newClient(t, ctx, addr, obs)

	// Первая команда на свежем клиенте форсит dial.
	require.NoError(t, client.Ping(ctx).Err(), "PING форсит dial")

	dials := metrics.Counters["redis_dials_total"]
	require.NotNil(t, dials, "redis_dials_total должна существовать")
	require.NotEmpty(t, dials.Calls, "должна быть хотя бы одна установка соединения")
	assert.True(t, hasAttrs(dials.Calls, map[string]string{"status": "ok", "network": "tcp"}),
		"dial со status=ok, network=tcp")

	dialDur := metrics.Histograms["redis_dial_duration_seconds"]
	require.NotNil(t, dialDur, "redis_dial_duration_seconds должна существовать")
	assert.NotEmpty(t, dialDur.Calls, "длительность dial должна записываться")

	// Спан dial с атрибутами транспорта и адресом ноды.
	assert.True(t, hasSpan(tracer, func(s *apitest.SpanRecord) bool {
		return s.Name == "redis dial" &&
			s.Kind == observability.SpanKindClient &&
			s.Attributes["db.operation"] == "dial" &&
			s.Attributes["network.transport"] == "tcp" &&
			s.Attributes["server.address"] != "" &&
			s.Status == observability.SpanStatusOK &&
			s.Ended
	}), "span redis dial с атрибутами и статусом OK")
}

// TestPipelineInstrumented: pipeline идёт через ProcessPipelineHook — отдельная
// метрика и спан с operation=pipeline (а не по команде на элемент).
func TestPipelineInstrumented(t *testing.T) {
	ctx := context.Background()
	addr := startRedis(t, ctx)

	_, metrics, tracer, obs := newObs()
	client := newClient(t, ctx, addr, obs)

	pipe := client.Pipeline()
	pipe.Set(ctx, "p", "1", 0)
	pipe.Get(ctx, "p")
	_, err := pipe.Exec(ctx)
	require.NoError(t, err, "pipeline Exec")

	requireCommand(t, metrics, "pipeline", "ok")
	assert.True(t, hasSpan(tracer, func(s *apitest.SpanRecord) bool {
		return s.Name == "redis pipeline" && s.Attributes["db.operation"] == "pipeline"
	}), "span pipeline")
}

// TestPoolStatsReporter: репортер снимает реальный PoolStats и публикует гейджи.
// Run останавливается отменой ctx; ждём его завершения перед чтением, чтобы не
// читать Calls конкурентно с горутиной.
func TestPoolStatsReporter(t *testing.T) {
	ctx := context.Background()
	addr := startRedis(t, ctx)

	_, metrics, _, obs := newObs()
	client := newClient(t, ctx, addr, obs)

	// Создаём хотя бы один коннект в пуле.
	require.NoError(t, client.Ping(ctx).Err())

	reporterCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	reporter := observabilityredis.NewPoolStatsReporter(client, obs,
		observabilityredis.WithPoolStatsInterval(50*time.Millisecond))
	go func() {
		reporter.Run(reporterCtx)
		close(done)
	}()

	time.Sleep(250 * time.Millisecond) // несколько тиков
	cancel()
	<-done // гарантируем, что писатель остановился

	require.NotNil(t, metrics.Gauges["redis_pool_total_conns"], "redis_pool_total_conns")
	assert.NotEmpty(t, metrics.Gauges["redis_pool_total_conns"].Calls, "total_conns должен публиковаться")
	require.NotNil(t, metrics.Gauges["redis_pool_idle_conns"], "redis_pool_idle_conns")
	assert.NotEmpty(t, metrics.Gauges["redis_pool_idle_conns"].Calls, "idle_conns должен публиковаться")
}

// --- helpers ---

func requireCommand(t *testing.T, metrics *apitest.Metrics, command, status string) {
	t.Helper()
	counter := metrics.Counters["redis_commands_total"]
	require.NotNil(t, counter, "redis_commands_total")
	assert.True(t, hasAttrs(counter.Calls, map[string]string{"command": command, "status": status}),
		"ожидалась команда %s со status=%s", command, status)
}

func hasAttrs(calls []apitest.MetricCall, want map[string]string) bool {
	for _, c := range calls {
		got := make(map[string]string, len(c.Attrs))
		for _, a := range c.Attrs {
			got[a.Key] = a.Value
		}
		match := true
		for k, v := range want {
			if got[k] != v {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}

func fieldValue(fields []observability.Field, key string) string {
	for _, f := range fields {
		if f.Key() == key {
			if s, ok := f.Value().(string); ok {
				return s
			}
		}
	}
	return ""
}

func hasSpan(tracer *apitest.Tracer, pred func(*apitest.SpanRecord) bool) bool {
	for _, s := range tracer.Spans {
		if pred(s) {
			return true
		}
	}
	return false
}
