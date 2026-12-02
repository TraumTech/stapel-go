package stapelobservability

import (
	"context"
	"io"
	"net/http"
	"testing"

	"github.com/TraumTech/stapel-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	dto "github.com/prometheus/client_model/go"
	"go.opentelemetry.io/otel/attribute"
)

func setCoordinates(t *testing.T) {
	t.Helper()
	t.Setenv(stapel.EnvCluster, "yc-paas-dev")
	t.Setenv(stapel.EnvNamespace, "my-api")
	t.Setenv(stapel.EnvNode, "node-1")
	t.Setenv(stapel.EnvPod, "my-api-abc12")
}

// OBS-09: координаты выкатки (DEP-21) подписывают экспозицию целиком — метки
// кластера и ноды на каждой серии, включая runtime-метрики мимо SDK.
func TestNew_CoordinatesSignMetricsExposition(t *testing.T) {
	setCoordinates(t)
	obs, port := newTestObserver(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go obs.Run(ctx)
	waitForServer(t, port)

	resp, err := http.Get("http://127.0.0.1:" + port + "/metrics")
	require.NoError(t, err)
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	body := string(raw)

	assert.Contains(t, body,
		`app_up{cluster="yc-paas-dev",environment="test",node="node-1",observability_version="unknown",service="test-service"} 1`)
	// Namespace и под у метрик ставит сбор — процесс их не эмитит.
	assert.NotContains(t, body, `namespace="my-api"`)
	assert.NotContains(t, body, `pod="my-api-abc12"`)
}

// Вне платформы координат нет — экспозиция прежняя.
func TestNew_WithoutCoordinatesExpositionUnchanged(t *testing.T) {
	obs, port := newTestObserver(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go obs.Run(ctx)
	waitForServer(t, port)

	resp, err := http.Get("http://127.0.0.1:" + port + "/metrics")
	require.NoError(t, err)
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	assert.Contains(t, string(raw),
		`app_up{environment="test",observability_version="unknown",service="test-service"} 1`)
	assert.NotContains(t, string(raw), `cluster=`)
}

// Одноимённая метка серии не перебивается подписью.
func TestWithLabelsKeepsExistingLabel(t *testing.T) {
	got := withLabels(
		[]*dto.LabelPair{labelPair("cluster", "own"), labelPair("le", "0.5")},
		[]*dto.LabelPair{labelPair("cluster", "yc-paas-dev"), labelPair("node", "node-1")},
	)
	values := map[string]string{}
	for _, l := range got {
		values[l.GetName()] = l.GetValue()
	}
	assert.Equal(t, map[string]string{"cluster": "own", "le": "0.5", "node": "node-1"}, values)
}

func TestCoordinates_TraceAttributes(t *testing.T) {
	c := coordinates{cluster: "yc-paas-dev", namespace: "my-api", node: "node-1", pod: "my-api-abc12"}
	assert.Equal(t, []attribute.KeyValue{
		attribute.String("k8s.cluster.name", "yc-paas-dev"),
		attribute.String("k8s.namespace.name", "my-api"),
		attribute.String("k8s.node.name", "node-1"),
		attribute.String("k8s.pod.name", "my-api-abc12"),
	}, c.traceAttributes())
	assert.Empty(t, coordinates{}.traceAttributes())
}

func TestCoordinates_LogFields(t *testing.T) {
	c := coordinates{cluster: "yc-paas-dev", pod: "my-api-abc12"}
	assert.Equal(t, map[string]any{"cluster": "yc-paas-dev", "pod": "my-api-abc12"}, c.logFields())
	assert.Empty(t, coordinates{}.logFields())
}

func TestCoordinatesFromEnv_ReadsLegacyNames(t *testing.T) {
	t.Setenv("PAAS_CLUSTER", "old-cluster")
	t.Setenv("PAAS_NAMESPACE", "old-ns")
	t.Setenv("PAAS_NODE", "old-node")
	t.Setenv("PAAS_POD", "old-pod")
	assert.Equal(t,
		coordinates{cluster: "old-cluster", namespace: "old-ns", node: "old-node", pod: "old-pod"},
		coordinatesOf(stapel.FromEnv()), "платформа до перехода кладёт только PAAS_*")

	t.Setenv(stapel.EnvCluster, "new-cluster")
	assert.Equal(t, "new-cluster", coordinatesOf(stapel.FromEnv()).cluster, "заданы оба имени — берётся STAPEL_*")
}
