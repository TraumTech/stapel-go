# Stapel Go SDK

Библиотека для сервисов на Go, выкатываемых платформой [Stapel](https://stapel.sh):
наблюдаемость и готовые подключения к тому, что платформа выдаёт сервису.

Общий между SDK разных языков — договор о переменных, которые выкатка кладёт
в под. Go SDK читает их и возвращает родные типы библиотек (`*pgxpool.Pool`,
`*grpc.Server`, `*grpc.ClientConn`), без своих обёрток.

## Структура

```
stapel-go/            # пакет stapel — договор о переменных пода, только стандартная библиотека
├── observability/    # интерфейсы наблюдаемости и интеграции с библиотеками
│   └── stapel/       # stapelobservability — Observer по правилам платформы
├── postgres/         # stapelpostgres — пул pgx к базе сервиса
└── grpc/             # stapelgrpc — gRPC-сервер и клиенты к соседям
```

Каждый каталог с `go.mod` — отдельный Go-модуль: сервис тянет только те
зависимости, которыми пользуется.

## Быстрый старт

```go
import (
    stapelgrpc "github.com/TraumTech/stapel-go/grpc"
    stapelobservability "github.com/TraumTech/stapel-go/observability/stapel"
    stapelpostgres "github.com/TraumTech/stapel-go/postgres"
)

ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
defer cancel()

obs, err := stapelobservability.New()
go obs.Run(ctx)

pool, err := stapelpostgres.NewPool(ctx, obs)
defer pool.Close()

billing, err := stapelgrpc.NewClient(obs, "billing")
defer billing.Close()

srv := stapelgrpc.NewServer(obs)
```

## Договор о переменных

| Переменная | Что это | Кто читает |
|---|---|---|
| `STAPEL_SERVICE` | имя сервиса | `stapel.FromEnv`, `stapelobservability.New` |
| `STAPEL_ENVIRONMENT` | окружение выкатки | то же |
| `STAPEL_CLUSTER`, `STAPEL_NAMESPACE`, `STAPEL_NODE`, `STAPEL_POD` | координаты экземпляра | то же |
| `POSTGRES_<ИМЯ>_URL` | доступ к базе `<имя>` из файла сервиса | `stapelpostgres.NewPool` |
| `<СОСЕД>_URL`, `<СОСЕД>_<ПРОЦЕСС>_URL` | адрес соседа из зависимостей | `stapelgrpc.NewClient` |

Прежние имена `PAAS_*` читаются, если `STAPEL_*` не заданы. Ресурс, которого
платформа не выдала, даёт `*stapel.MissingVariableError` с именем переменной.

## Пакет stapel

```go
rt := stapel.FromEnv()   // Service, Environment, Cluster, Namespace, Node, Pod
if !rt.Deployed() {
    // локальный запуск: переменных платформы нет
}
```

## Наблюдаемость

`stapelobservability.New()` собирает Observer (zerolog, Prometheus,
OpenTelemetry) и подписывает телеметрию именем сервиса, окружением и
координатами из переменных платформы. Вне платформы имя сервиса задаётся
опцией:

```go
obs, err := stapelobservability.New(stapelobservability.WithServiceName("my-service"))
```

Подробнее — [observability](observability/README.md).

## Postgres

```go
pool, err := stapelpostgres.NewPool(ctx, obs)                                         // база main: POSTGRES_MAIN_URL
pool, err := stapelpostgres.NewPool(ctx, obs, stapelpostgres.WithDatabase("analytics")) // POSTGRES_ANALYTICS_URL
pool, err := stapelpostgres.NewPool(ctx, obs, stapelpostgres.WithVariable("DATABASE_URL"))
pool, err := stapelpostgres.NewPool(ctx, obs, stapelpostgres.WithURL("postgres://localhost:5432/app"))
```

Пул возвращается с проверенным соединением; запросы попадают в логи, метрики
и трассы, состояние пула — в метрики на всё время `obs.Run`.

## gRPC

```go
srv := stapelgrpc.NewServer(obs)                 // входящие вызовы наблюдаются
conn, err := stapelgrpc.NewClient(obs, "billing") // адрес из BILLING_URL
conn, err := stapelgrpc.NewClient(obs, "billing", stapelgrpc.WithProcess("internal")) // BILLING_INTERNAL_URL
conn, err := stapelgrpc.NewClient(obs, "billing", stapelgrpc.WithTarget("localhost:9090"))
```

## Переход с paas-observability-sdk

Меняются только пути импорта, имена пакетов прежние:

| Было | Стало |
|---|---|
| `github.com/TraumTech/paas-observability-sdk` | `github.com/TraumTech/stapel-go/observability` |
| `…/paas-observability-sdk/sdk/observability<имя>` | `…/stapel-go/observability/<имя>` |
| `…/sdk/observabilitydefault`, пакет `observabilitydefault` | `…/stapel-go/observability/stapel`, пакет `stapelobservability` |

`observabilitydefault.New(serviceName, environment, opts...)` становится
`stapelobservability.New(opts...)`: в поде аргументы не нужны, а там, где
платформа ещё не кладёт `STAPEL_SERVICE`, имя передаётся
`WithServiceName(serviceName)`.

## Разработка и релизы

См. [CONTRIBUTING.md](CONTRIBUTING.md).
