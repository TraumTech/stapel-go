# integration

Интеграционные тесты SDK против реальных зависимостей, поднимаемых через
[testcontainers](https://golang.testcontainers.org/).

Это **отдельный Go-модуль**, намеренно **не включённый в корневой `go.work`**:

- тяжёлый граф testcontainers/Docker поднял бы через MVS версии общих зависимостей
  (grpc, protobuf, otel/sdk, x/sys, ...), и в общем workspace продуктовые SDK
  собирались бы против этих поднятых версий. Здесь это влияет только на запуск
  интеграционных тестов;
- CI (`go test ./...` по модулям из корневого `go.work`) его не запускает — нужен Docker.

У модуля **свой `go.work`** (`observability/integration/go.work`), который `use`-ит локальные SDK.
go берёт ближайший вверх по дереву go.work, поэтому из каталога `observability/integration/`
используется именно он — **`GOWORK=off` не нужен**, а корневой workspace остаётся
чистым. `replace`-директивы в `go.mod` оставлены сознательно: сентинел-версии
`v0.0.0` не существуют в gitlab, а при `GOPROXY=direct`/`GOPRIVATE=gitlab` без
`replace` go пытается резолвить ребро графа `v0.0.0` по сети; `replace` делает граф
разрешимым оффлайн.

## Запуск

Требуется запущенный Docker. Тесты под build-тегом `integration`:

```bash
cd observability/integration
go test -tags=integration ./...

# один SDK
go test -tags=integration ./redis/...
```

Без тега `-tags=integration` пакеты пусты — `go test ./...` ничего не делает.

## Структура

```
integration/
├── go.mod
├── franzgo/        # observabilityfranzgo ↔ реальная Kafka (franz-go)
├── kafkago/        # observabilitykafkago ↔ реальная Kafka (kafka-go)
├── redis/          # observabilityredis ↔ реальный Redis (go-redis)
└── river/          # observabilityriver ↔ реальный River + Postgres (riverqueue)
```

Добавление SDK: создать подпакет (например `redis/`), положить туда
`*_test.go` под `//go:build integration`, при необходимости добавить
testcontainers-модуль; локальный SDK добавить и в `use` (`go.work`), и в
`require`+`replace` (`go.mod`).
