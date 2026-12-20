// Package stapelpostgres выдаёт пул pgx к базе, которую платформа Stapel
// провижинит сервису по его файлу сервиса.
package stapelpostgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/TraumTech/stapel-go"
	"github.com/TraumTech/stapel-go/observability"
	"github.com/TraumTech/stapel-go/observability/pgx"
)

const defaultDatabase = "main"

type Option func(*options)

type options struct {
	database string
	variable string
	url      string
}

// WithDatabase выбирает базу по имени из файла сервиса: адрес берётся из
// POSTGRES_<ИМЯ>_URL. По умолчанию — "main".
func WithDatabase(name string) Option {
	return func(o *options) { o.database = name }
}

// WithVariable задаёт имя переменной с адресом явно — для баз, объявленных с
// собственным variable (например, DATABASE_URL).
func WithVariable(name string) Option {
	return func(o *options) { o.variable = name }
}

// WithURL задаёт адрес напрямую, минуя переменные: локальный запуск и тесты.
func WithURL(url string) Option {
	return func(o *options) { o.url = url }
}

// NewPool открывает пул к базе сервиса и проверяет соединение. Запросы
// попадают в логи, метрики и трассы obs, состояние пула — в метрики на всё
// время obs.Run. Закрывает пул вызывающий.
//
// Приоритет адреса: WithURL > WithVariable > WithDatabase > POSTGRES_MAIN_URL.
func NewPool(ctx context.Context, obs observability.Observer, opts ...Option) (*pgxpool.Pool, error) {
	o := &options{database: defaultDatabase}
	for _, opt := range opts {
		opt(o)
	}

	url, err := o.resolveURL()
	if err != nil {
		return nil, err
	}
	config, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("stapelpostgres: parsing the database address: %w", err)
	}
	config.ConnConfig.Tracer = observabilitypgx.NewTracer(obs)

	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("stapelpostgres: creating the pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("stapelpostgres: checking the connection: %w", err)
	}

	reporter := observabilitypgx.NewPoolStatsReporter(pool, obs)
	obs.Register(func(ctx context.Context) error {
		reporter.Run(ctx)
		return nil
	})
	return pool, nil
}

func (o *options) resolveURL() (string, error) {
	if o.url != "" {
		return o.url, nil
	}
	variable := o.variable
	if variable == "" {
		variable = stapel.PostgresVariable(o.database)
	}
	return stapel.Lookup(variable)
}
