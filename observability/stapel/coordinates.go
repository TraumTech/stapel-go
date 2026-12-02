package stapelobservability

import (
	"sort"

	"github.com/TraumTech/stapel-go"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"go.opentelemetry.io/otel/attribute"
)

// coordinates — координаты экземпляра из переменных выкатки. Заданы —
// телеметрия подписывается ими автоматически; не заданы (локальный запуск,
// CI, CLI) — подписи просто нет.
type coordinates struct {
	cluster   string
	namespace string
	node      string
	pod       string
}

func coordinatesOf(rt stapel.Runtime) coordinates {
	return coordinates{cluster: rt.Cluster, namespace: rt.Namespace, node: rt.Node, pod: rt.Pod}
}

// logFields — поля каждой записи лога; все четыре координаты, у логов
// процесса другого источника namespace/пода нет.
func (c coordinates) logFields() map[string]any {
	fields := map[string]any{}
	if c.cluster != "" {
		fields["cluster"] = c.cluster
	}
	if c.namespace != "" {
		fields["namespace"] = c.namespace
	}
	if c.node != "" {
		fields["node"] = c.node
	}
	if c.pod != "" {
		fields["pod"] = c.pod
	}
	return fields
}

// traceAttributes — атрибуты ресурса трасс по семантическим конвенциям OTel.
func (c coordinates) traceAttributes() []attribute.KeyValue {
	var attrs []attribute.KeyValue
	if c.cluster != "" {
		attrs = append(attrs, attribute.String("k8s.cluster.name", c.cluster))
	}
	if c.namespace != "" {
		attrs = append(attrs, attribute.String("k8s.namespace.name", c.namespace))
	}
	if c.node != "" {
		attrs = append(attrs, attribute.String("k8s.node.name", c.node))
	}
	if c.pod != "" {
		attrs = append(attrs, attribute.String("k8s.pod.name", c.pod))
	}
	return attrs
}

// metricLabels — метки экспозиции метрик: только кластер и нода. Namespace и
// под сознательно не ставятся — их к каждой серии приклеивает сам сбор, а
// одноимённая метка приложения при honor_labels: false превращалась бы в
// exported_*-дубль.
func (c coordinates) metricLabels() []*dto.LabelPair {
	var labels []*dto.LabelPair
	if c.cluster != "" {
		labels = append(labels, labelPair("cluster", c.cluster))
	}
	if c.node != "" {
		labels = append(labels, labelPair("node", c.node))
	}
	return labels
}

func labelPair(name, value string) *dto.LabelPair {
	return &dto.LabelPair{Name: &name, Value: &value}
}

// labeledGatherer подписывает координатами каждую серию экспозиции — в том
// числе runtime-метрики (go_*, process_*), которые регистрируются мимо SDK и
// SDK-обогащением (service/environment) не покрываются. Уже существующая у
// серии одноимённая метка не перебивается.
type labeledGatherer struct {
	prometheus.Gatherer
	labels []*dto.LabelPair
}

func (g labeledGatherer) Gather() ([]*dto.MetricFamily, error) {
	families, err := g.Gatherer.Gather()
	if err != nil {
		return families, err
	}
	for _, family := range families {
		for _, metric := range family.Metric {
			metric.Label = withLabels(metric.Label, g.labels)
		}
	}
	return families, nil
}

func withLabels(existing, add []*dto.LabelPair) []*dto.LabelPair {
	for _, label := range add {
		taken := false
		for _, e := range existing {
			if e.GetName() == label.GetName() {
				taken = true
				break
			}
		}
		if !taken {
			existing = append(existing, label)
		}
	}
	sort.Slice(existing, func(i, j int) bool { return existing[i].GetName() < existing[j].GetName() })
	return existing
}
