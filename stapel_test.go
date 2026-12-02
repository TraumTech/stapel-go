package stapel

import (
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"pgregory.net/rapid"
)

func TestFromEnv_ReadsPlatformVariables(t *testing.T) {
	t.Setenv(EnvService, "my-api")
	t.Setenv(EnvEnvironment, "prod")
	t.Setenv(EnvCluster, "apps-ru-7")
	t.Setenv(EnvNamespace, "my-api-prod")
	t.Setenv(EnvNode, "node-1")
	t.Setenv(EnvPod, "my-api-abc12")

	rt := FromEnv()

	require.Equal(t, Runtime{
		Service: "my-api", Environment: "prod", Cluster: "apps-ru-7",
		Namespace: "my-api-prod", Node: "node-1", Pod: "my-api-abc12",
	}, rt)
	require.True(t, rt.Deployed())
}

func TestFromEnv_FallsBackToLegacyNames(t *testing.T) {
	t.Setenv("PAAS_ENVIRONMENT", "dev")
	t.Setenv("PAAS_CLUSTER", "old-cluster")
	t.Setenv("PAAS_POD", "old-pod")

	rt := FromEnv()

	require.Equal(t, "dev", rt.Environment)
	require.Equal(t, "old-cluster", rt.Cluster)
	require.Equal(t, "old-pod", rt.Pod)
}

func TestFromEnv_NewNameWinsOverLegacy(t *testing.T) {
	t.Setenv(EnvCluster, "new")
	t.Setenv("PAAS_CLUSTER", "old")

	require.Equal(t, "new", FromEnv().Cluster)
}

func TestFromEnv_OutsidePlatform(t *testing.T) {
	rt := FromEnv()

	require.Equal(t, Runtime{}, rt)
	require.False(t, rt.Deployed())
}

func TestLookup(t *testing.T) {
	t.Setenv("BILLING_URL", "http://billing:8080")

	v, err := Lookup("BILLING_URL")
	require.NoError(t, err)
	require.Equal(t, "http://billing:8080", v)

	_, err = Lookup("ABSENT_URL")
	var missing *MissingVariableError
	require.ErrorAs(t, err, &missing)
	require.Equal(t, "ABSENT_URL", missing.Name)
	require.Contains(t, err.Error(), "ABSENT_URL")
}

func TestVariableNames(t *testing.T) {
	require.Equal(t, "POSTGRES_URL", PostgresVariable(""))
	require.Equal(t, "POSTGRES_MAIN_URL", PostgresVariable("main"))
	require.Equal(t, "PAAS_BACKEND_URL", ServiceVariable("paas-backend", ""))
	require.Equal(t, "PAAS_BACKEND_INTERNAL_URL", ServiceVariable("paas-backend", "internal"))
}

var envNamePattern = regexp.MustCompile(`^[A-Z0-9_]+_URL$`)

func TestVariableNames_Properties(t *testing.T) {
	kebab := rapid.StringMatching(`[a-z][a-z0-9]{0,8}(-[a-z0-9]{1,8}){0,3}`)

	rapid.Check(t, func(t *rapid.T) {
		service := kebab.Draw(t, "service")
		process := kebab.Draw(t, "process")
		database := kebab.Draw(t, "database")

		single := ServiceVariable(service, "")
		multi := ServiceVariable(service, process)
		pg := PostgresVariable(database)

		require.Regexp(t, envNamePattern, single)
		require.Regexp(t, envNamePattern, multi)
		require.Regexp(t, envNamePattern, pg)
		require.True(t, strings.HasPrefix(multi, strings.TrimSuffix(single, "URL")),
			"адрес процесса продолжает имя соседа")
		require.True(t, strings.HasPrefix(pg, "POSTGRES_"))
	})
}
