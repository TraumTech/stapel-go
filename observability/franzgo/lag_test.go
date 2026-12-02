package observabilityfranzgo

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/TraumTech/stapel-go/observability"
	"github.com/TraumTech/stapel-go/observability/apitest"
)

// fakeAdmin — мок lagAdmin, отдающий заранее заданные ответы по очереди.
type fakeAdmin struct {
	responses []kadm.DescribedGroupLags
	err       error
	calls     int
}

func (a *fakeAdmin) Lag(_ context.Context, _ ...string) (kadm.DescribedGroupLags, error) {
	if a.err != nil {
		return nil, a.err
	}
	resp := a.responses[a.calls%len(a.responses)]
	a.calls++
	return resp, nil
}

const testGroup = "test-group"

func describedLag(memberLags ...kadm.GroupMemberLag) kadm.DescribedGroupLags {
	gl := make(kadm.GroupLag)
	for _, ml := range memberLags {
		if gl[ml.Topic] == nil {
			gl[ml.Topic] = make(map[int32]kadm.GroupMemberLag)
		}
		gl[ml.Topic][ml.Partition] = ml
	}
	return kadm.DescribedGroupLags{testGroup: {Group: testGroup, Lag: gl}}
}

func newTestLagReporter(admin lagAdmin) (*LagReporter, *apitest.Logger, *apitest.Metrics) {
	logger := &apitest.Logger{}
	metrics := apitest.NewMetrics()
	obs := observability.New("test", "test", logger, metrics, &apitest.Tracer{})
	r := &LagReporter{
		admin:    admin,
		group:    testGroup,
		interval: time.Second,
		logger:   obs,
		lag: obs.Gauge("kafka_consumer_lag",
			observability.WithLabels("group", "topic", "partition")),
		seen: make(map[lagKey]struct{}),
	}
	return r, logger, metrics
}

func TestLagReporterPerPartition(t *testing.T) {
	admin := &fakeAdmin{responses: []kadm.DescribedGroupLags{
		describedLag(
			kadm.GroupMemberLag{Topic: "orders", Partition: 0, Lag: 10},
			kadm.GroupMemberLag{Topic: "orders", Partition: 1, Lag: 5},
		),
	}}
	r, _, metrics := newTestLagReporter(admin)

	r.report(context.Background())

	calls := metrics.Gauges["kafka_consumer_lag"].Calls
	require.Len(t, calls, 2)
	assert.Equal(t, float64(10), calls[0].Value)
	assert.Contains(t, calls[0].Attrs, observability.KeyValue{Key: "topic", Value: "orders"})
	assert.Contains(t, calls[0].Attrs, observability.KeyValue{Key: "partition", Value: "0"})
	assert.Contains(t, calls[0].Attrs, observability.KeyValue{Key: "group", Value: testGroup})
	assert.Equal(t, float64(5), calls[1].Value)
	assert.Contains(t, calls[1].Attrs, observability.KeyValue{Key: "partition", Value: "1"})
}

// Партиции с Lag == -1 (ошибка commit/list-offset) не публикуются.
func TestLagReporterSkipsNegativeLag(t *testing.T) {
	admin := &fakeAdmin{responses: []kadm.DescribedGroupLags{
		describedLag(
			kadm.GroupMemberLag{Topic: "orders", Partition: 0, Lag: 7},
			kadm.GroupMemberLag{Topic: "orders", Partition: 1, Lag: -1},
		),
	}}
	r, _, metrics := newTestLagReporter(admin)

	r.report(context.Background())

	calls := metrics.Gauges["kafka_consumer_lag"].Calls
	require.Len(t, calls, 1)
	assert.Equal(t, float64(7), calls[0].Value)
}

// Партиция, исчезнувшая между циклами, обнуляется, чтобы gauge не застрял.
func TestLagReporterZeroesVanishedPartitions(t *testing.T) {
	admin := &fakeAdmin{responses: []kadm.DescribedGroupLags{
		describedLag(
			kadm.GroupMemberLag{Topic: "orders", Partition: 0, Lag: 10},
			kadm.GroupMemberLag{Topic: "orders", Partition: 1, Lag: 5},
		),
		describedLag(
			kadm.GroupMemberLag{Topic: "orders", Partition: 0, Lag: 3},
		),
	}}
	r, _, metrics := newTestLagReporter(admin)

	r.report(context.Background())
	r.report(context.Background())

	calls := metrics.Gauges["kafka_consumer_lag"].Calls
	require.Len(t, calls, 4) // цикл1: p0=10,p1=5; цикл2: p0=3 + обнуление p1
	last := calls[3]
	assert.Equal(t, float64(0), last.Value)
	assert.Contains(t, last.Attrs, observability.KeyValue{Key: "partition", Value: "1"})
}

func TestLagReporterFetchError(t *testing.T) {
	admin := &fakeAdmin{err: errors.New("coordinator unavailable")}
	r, logger, metrics := newTestLagReporter(admin)

	r.report(context.Background())

	assert.Empty(t, metrics.Gauges["kafka_consumer_lag"].Calls)
	require.NotEmpty(t, logger.Entries)
	assert.Equal(t, "error", logger.Entries[0].Level)
}

// newLagReporter регистрирует Run в lifecycle Observer'а — obs.Run сам запускает
// репортёр, без отдельного go reporter.Run(ctx).
func TestNewLagReporterRegistersWithObserver(t *testing.T) {
	admin := &fakeAdmin{responses: []kadm.DescribedGroupLags{
		describedLag(kadm.GroupMemberLag{Topic: "orders", Partition: 0, Lag: 4}),
	}}
	metrics := apitest.NewMetrics()
	obs := observability.New("test", "test", &apitest.Logger{}, metrics, &apitest.Tracer{})

	newLagReporter(obs, admin, testGroup, WithLagInterval(time.Hour))

	// Run выполняет первый report до цикла, поэтому отмена сразу после старта всё
	// равно гарантирует один отчёт. Ждём возврата Run — после этого писателей в
	// метрики нет, чтение .Calls безопасно (без гонки с горутиной репортёра).
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- obs.Run(ctx) }()
	cancel()
	require.NoError(t, <-done)

	require.NotNil(t, metrics.Gauges["kafka_consumer_lag"])
	assert.GreaterOrEqual(t, len(metrics.Gauges["kafka_consumer_lag"].Calls), 1)
}

// Run немедленно публикует первый отчёт и выходит по отмене ctx.
func TestLagReporterRunReportsImmediately(t *testing.T) {
	admin := &fakeAdmin{responses: []kadm.DescribedGroupLags{
		describedLag(kadm.GroupMemberLag{Topic: "orders", Partition: 0, Lag: 1}),
	}}
	r, _, metrics := newTestLagReporter(admin)
	r.interval = time.Hour // тикер не должен сработать в тесте

	// report выполняется до цикла, поэтому одного отчёта достаточно даже при
	// немедленной отмене. Читаем .Calls только после возврата Run — без гонки.
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	cancel()
	require.NoError(t, <-done)

	assert.Len(t, metrics.Gauges["kafka_consumer_lag"].Calls, 1)
}
