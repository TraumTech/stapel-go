package observabilityfranzgo

import (
	"context"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/TraumTech/stapel-go/observability"
)

// lagAdmin — часть kadm.Client, нужная репортёру. Выделена в интерфейс ради
// тестируемости; в проде реализуется *kadm.Client.
type lagAdmin interface {
	Lag(ctx context.Context, groups ...string) (kadm.DescribedGroupLags, error)
}

// lagKey идентифицирует серию метрики lag'а — топик и партиция.
type lagKey struct {
	topic     string
	partition int32
}

// LagReporter периодически опрашивает координатора группы и публикует отставание
// consumer-группы в gauge kafka_consumer_lag в разрезе topic/partition.
//
// В отличие от Producer/Consumer/Hooks, lag — это не событие клиента, а
// admin-запрос (kadm.Lag), поэтому репортёр работает отдельной горутиной.
// Конструктор сам регистрирует репортёр в жизненном цикле Observer'а
// (obs.Register), поэтому отдельно запускать Run не нужно — он стартует вместе
// с obs.Run.
type LagReporter struct {
	admin    lagAdmin
	group    string
	interval time.Duration
	logger   observability.Logger
	lag      observability.Gauge

	// seen — серии (topic/partition), выставленные в прошлом цикле. Нужны, чтобы
	// обнулить отставание исчезнувших партиций (ребаланс, отзыв партиции) и не
	// оставлять «висящие» значения в gauge. Доступ только из Run-горутины.
	seen map[lagKey]struct{}
}

// NewLagReporter создаёт репортёр отставания для consumer-группы group и
// регистрирует его в жизненном цикле Observer'а (obs.Register) — Run стартует
// вместе с obs.Run, отдельно запускать его не нужно.
// client используется только для admin-запросов (kadm) и не модифицируется.
func NewLagReporter(obs observability.Observer, client *kgo.Client, group string, opts ...Option) *LagReporter {
	return newLagReporter(obs, kadm.NewClient(client), group, opts...)
}

// newLagReporter — внутренний конструктор поверх абстрактного lagAdmin
// (для тестируемости без реального kgo.Client).
func newLagReporter(obs observability.Observer, admin lagAdmin, group string, opts ...Option) *LagReporter {
	o := resolveOptions(opts)
	r := &LagReporter{
		admin:    admin,
		group:    group,
		interval: o.lagInterval,
		logger:   obs,
		lag: obs.Gauge("kafka_consumer_lag",
			observability.WithHelp("Отставание consumer-группы (число несчитанных записей) по топик-партициям"),
			observability.WithLabels("group", "topic", "partition"),
		),
		seen: make(map[lagKey]struct{}),
	}
	obs.Register(r.Run)
	return r
}

// Run публикует отставание сразу и далее каждые interval, пока не отменят ctx.
// Возвращает nil по ctx.Done(); ошибки опроса логируются и не прерывают цикл.
func (r *LagReporter) Run(ctx context.Context) error {
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()

	r.report(ctx)
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			r.report(ctx)
		}
	}
}

func (r *LagReporter) report(ctx context.Context) {
	lags, err := r.admin.Lag(ctx, r.group)
	if err != nil {
		r.logger.Error(ctx, "kafka consumer lag fetch failed",
			observability.String("group", r.group), observability.Err(err))
		return
	}

	gl, ok := lags[r.group]
	if !ok {
		return
	}
	if err := gl.Error(); err != nil {
		r.logger.Error(ctx, "kafka consumer lag describe failed",
			observability.String("group", r.group), observability.Err(err))
		return
	}

	current := make(map[lagKey]struct{}, len(r.seen))
	for _, ml := range gl.Lag.Sorted() {
		// Lag == -1 означает ошибку commit'а или list-offset по этой партиции —
		// отставание неизвестно, серию не публикуем.
		if ml.Lag < 0 {
			continue
		}
		key := lagKey{topic: ml.Topic, partition: ml.Partition}
		current[key] = struct{}{}
		r.lag.Set(ctx, float64(ml.Lag), r.attrs(ml.Topic, ml.Partition)...)
	}

	// Обнуляем партиции, исчезнувшие с прошлого цикла, чтобы gauge не застрял на
	// устаревшем значении.
	for key := range r.seen {
		if _, stillPresent := current[key]; !stillPresent {
			r.lag.Set(ctx, 0, r.attrs(key.topic, key.partition)...)
		}
	}
	r.seen = current
}

func (r *LagReporter) attrs(topic string, partition int32) []observability.KeyValue {
	return []observability.KeyValue{
		{Key: "group", Value: r.group},
		{Key: "topic", Value: topic},
		{Key: "partition", Value: strconv.Itoa(int(partition))},
	}
}
