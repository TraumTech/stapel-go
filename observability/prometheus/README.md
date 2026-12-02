# observabilityprometheus

Адаптер Prometheus `client_golang` к интерфейсу `observability.Metrics`.

## Использование

```go
import (
    "github.com/prometheus/client_golang/prometheus"
    "github.com/TraumTech/stapel-go/observability/prometheus"
)

metrics := observabilityprometheus.New(prometheus.DefaultRegisterer)
```

## Создание метрик

```go
counter := metrics.Counter("http_requests_total",
    observability.WithDescription("Total HTTP requests"),
    observability.WithLabels("method", "status"),
)

histogram := metrics.Histogram("http_request_duration_seconds",
    observability.WithDescription("HTTP request duration"),
    observability.WithLabels("method", "status"),
    observability.WithBuckets([]float64{0.01, 0.05, 0.1, 0.5, 1, 5}),
)

counter.Inc(ctx, observability.KeyValue{Key: "method", Value: "GET"}, ...)
histogram.Observe(ctx, duration.Seconds(), ...)
```

Метрики создаются лениво и регистрируются в переданном `prometheus.Registerer` при первом вызове.

## Нативные гистограммы

По умолчанию гистограммы эмитят только классические бакеты (`_bucket{le=...}`).
Нативные (sparse) гистограммы включаются опционально. При включении используется
режим **dual-emission**: вместе с классическими бакетами эмитится нативное
представление с экспоненциальными бакетами. Это безопасно для существующих
дашбордов и алертов — классические бакеты сохраняются, — а бэкенды с поддержкой
нативных гистограмм (Thanos, Prometheus с `--enable-feature=native-histograms`,
Mimir) дополнительно хранят нативное представление.

```go
// По умолчанию: только классические бакеты.
metrics := observabilityprometheus.New(reg)

// Включить нативные гистограммы (dual-emission, фактор 1.1 — schema 3).
metrics := observabilityprometheus.New(reg,
    observabilityprometheus.WithNativeHistograms(),
)

// Включить с тонкой настройкой разрешения (фактор должен быть > 1; меньше — точнее).
metrics := observabilityprometheus.New(reg,
    observabilityprometheus.WithNativeHistogramBucketFactor(1.05),
)
```

Параметры по умолчанию: фактор `1.1`, лимит бакетов на серию `160`,
минимальный интервал сброса `1h` — это ограничивает рост числа бакетов при
наблюдениях с высокой дисперсией.

### Что нужно на стороне инфраструктуры

- **Скрейп через protobuf.** Нативные гистограммы передаются только в
  protobuf-формате экспозиции; `promhttp` согласует его автоматически, если
  Prometheus запрашивает (включается `--enable-feature=native-histograms`).
  Без этого скрейпер получит только классические бакеты — изменений в поведении
  не будет.
- **Хранилище.** Бэкенд должен хранить нативные гистограммы (Prometheus с
  `--enable-feature=native-histograms`, Thanos, Mimir). VictoriaMetrics
  скрейпить их не умеет — для неё см. гистограммы VictoriaMetrics ниже.
- **PromQL.** Для нативных гистограмм квантиль считается без агрегации по `le`:
  `histogram_quantile(0.95, sum(rate(metric[5m])))`. Классические запросы по
  `metric_bucket`/`le` продолжают работать, пока включено dual-emission.

## Гистограммы VictoriaMetrics (vmrange)

Альтернатива нативным гистограммам для стека на VictoriaMetrics: бакеты
создаются автоматически по log-шкале (~18 на десятичный порядок), эмитятся
только непустые, `WithBuckets` игнорируется. Экспозиция — обычный текстовый
формат, protobuf-скрейп не нужен:

```
<name>_bucket{vmrange="1.896e-01...2.154e-01", ...} 3
<name>_sum{...} 0.6
<name>_count{...} 3
```

```go
metrics := observabilityprometheus.New(reg,
    observabilityprometheus.WithVMHistograms(),
)
```

Классическая гистограмма (`le`-бакеты) при этом не эмитится — режим замещающий,
не dual-emission. `WithVMHistograms` имеет приоритет над `WithNativeHistograms`.
Counter и Gauge не затрагиваются.

Что нужно знать:

- **Хранилище — VictoriaMetrics.** `histogram_quantile` в MetricsQL понимает
  vmrange-бакеты напрямую, существующие запросы вида
  `histogram_quantile(0.95, rate(metric_bucket[5m]))` продолжают работать.
  Чистый PromQL (Prometheus/Thanos/Mimir) vmrange не понимает.
- **Exemplars не эмитятся** для гистограмм в этом режиме: формат VictoriaMetrics
  их не определяет (у Counter exemplars сохраняются).
- **Отрицательные значения и NaN игнорируются** — семантика гистограмм
  VictoriaMetrics.
