package stapelpostgres

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"pgregory.net/rapid"

	"github.com/TraumTech/stapel-go"
	"github.com/TraumTech/stapel-go/observability"
	"github.com/TraumTech/stapel-go/observability/apitest"
)

// testPostgresURL — живая база для тестов подключения; без неё они пропускаются.
const testPostgresURL = "STAPEL_TEST_POSTGRES_URL"

func newObserver() (observability.Observer, *apitest.Tracer, *apitest.Metrics) {
	obs := apitest.NewObserver()
	return obs, obs.Tracer, obs.Metrics
}

func resolve(opts ...Option) (string, error) {
	o := &options{database: defaultDatabase}
	for _, opt := range opts {
		opt(o)
	}
	return o.resolveURL()
}

func TestResolveURL_DefaultDatabaseIsMain(t *testing.T) {
	t.Setenv("POSTGRES_MAIN_URL", "postgres://main")

	url, err := resolve()

	require.NoError(t, err)
	require.Equal(t, "postgres://main", url)
}

func TestResolveURL_NamedDatabase(t *testing.T) {
	t.Setenv("POSTGRES_MAIN_URL", "postgres://main")
	t.Setenv("POSTGRES_ANALYTICS_URL", "postgres://analytics")

	url, err := resolve(WithDatabase("analytics"))

	require.NoError(t, err)
	require.Equal(t, "postgres://analytics", url)
}

func TestResolveURL_ExplicitVariable(t *testing.T) {
	t.Setenv("POSTGRES_MAIN_URL", "postgres://main")
	t.Setenv("DATABASE_URL", "postgres://legacy")

	url, err := resolve(WithVariable("DATABASE_URL"))

	require.NoError(t, err)
	require.Equal(t, "postgres://legacy", url)
}

func TestResolveURL_MissingVariableIsNamed(t *testing.T) {
	_, err := resolve(WithDatabase("analytics"))

	var missing *stapel.MissingVariableError
	require.ErrorAs(t, err, &missing)
	require.Equal(t, "POSTGRES_ANALYTICS_URL", missing.Name)
}

// Приоритет адреса: WithURL > WithVariable > WithDatabase, при любом порядке опций.
func TestResolveURL_Priority(t *testing.T) {
	t.Setenv("POSTGRES_MAIN_URL", "postgres://main")
	t.Setenv("POSTGRES_OTHER_URL", "postgres://other")
	t.Setenv("CUSTOM_URL", "postgres://custom")

	rapid.Check(t, func(t *rapid.T) {
		withURL := rapid.Bool().Draw(t, "url")
		withVariable := rapid.Bool().Draw(t, "variable")
		withDatabase := rapid.Bool().Draw(t, "database")

		var opts []Option
		want := "postgres://main"
		if withDatabase {
			opts = append(opts, WithDatabase("other"))
			want = "postgres://other"
		}
		if withVariable {
			opts = append(opts, WithVariable("CUSTOM_URL"))
			want = "postgres://custom"
		}
		if withURL {
			opts = append(opts, WithURL("postgres://direct"))
			want = "postgres://direct"
		}
		opts = rapid.Permutation(opts).Draw(t, "order")

		got, err := resolve(opts...)

		require.NoError(t, err)
		require.Equal(t, want, got)
	})
}

func TestNewPool_MissingVariable(t *testing.T) {
	obs, _, _ := newObserver()

	_, err := NewPool(context.Background(), obs)

	var missing *stapel.MissingVariableError
	require.ErrorAs(t, err, &missing)
	require.Equal(t, "POSTGRES_MAIN_URL", missing.Name)
}

func TestNewPool_InvalidURL(t *testing.T) {
	obs, _, _ := newObserver()

	_, err := NewPool(context.Background(), obs, WithURL("postgres://user@host:notaport/db"))

	require.ErrorContains(t, err, "parsing the database address")
}

func TestNewPool_UnreachableDatabase(t *testing.T) {
	obs, _, _ := newObserver()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := NewPool(ctx, obs, WithURL("postgres://user@127.0.0.1:1/db?connect_timeout=1"))

	require.ErrorContains(t, err, "checking the connection")
}

func TestNewPool_ConnectsAndObserves(t *testing.T) {
	url := os.Getenv(testPostgresURL)
	if url == "" {
		t.Skipf("%s не задана", testPostgresURL)
	}
	t.Setenv("POSTGRES_MAIN_URL", url)
	obs, tracer, metrics := newObserver()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pool, err := NewPool(ctx, obs)
	require.NoError(t, err)
	defer pool.Close()

	var one int
	require.NoError(t, pool.QueryRow(ctx, "SELECT 1").Scan(&one))
	require.Equal(t, 1, one)
	require.NotEmpty(t, tracer.Spans, "запрос виден в трассах")

	done := make(chan error, 1)
	go func() { done <- obs.Run(ctx) }()
	require.Eventually(t, func() bool {
		return metrics.Gauge("pgx_pool_max_conns").(*apitest.Gauge).CallCount() > 0
	}, 5*time.Second, 20*time.Millisecond, "состояние пула попадает в метрики")
	cancel()
	require.NoError(t, <-done)
}
