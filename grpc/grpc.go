// Package stapelgrpc выдаёт gRPC-сервер и клиентов к соседям по правилам
// платформы Stapel: наблюдаемость подключена, адрес соседа берётся из
// переменной, которую кладёт выкатка.
package stapelgrpc

import (
	"fmt"
	"net/url"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/TraumTech/stapel-go"
	"github.com/TraumTech/stapel-go/observability"
	"github.com/TraumTech/stapel-go/observability/grpc"
)

// NewServer создаёт сервер, входящие вызовы которого попадают в логи, метрики
// и трассы obs. Свои интерсепторы из opts выполняются после наблюдаемости.
func NewServer(obs observability.Observer, opts ...grpc.ServerOption) *grpc.Server {
	interceptor := observabilitygrpc.NewInterceptor(obs)
	base := []grpc.ServerOption{
		grpc.ChainUnaryInterceptor(interceptor.UnaryServerInterceptor()),
		grpc.ChainStreamInterceptor(interceptor.StreamServerInterceptor()),
	}
	return grpc.NewServer(append(base, opts...)...)
}

type ClientOption func(*clientOptions)

type clientOptions struct {
	process string
	target  string
	dial    []grpc.DialOption
}

// WithProcess выбирает процесс соседа, у которого слушающих процессов
// несколько: адрес берётся из <СОСЕД>_<ПРОЦЕСС>_URL.
func WithProcess(name string) ClientOption {
	return func(o *clientOptions) { o.process = name }
}

// WithTarget задаёт адрес напрямую, минуя переменные: локальный запуск и тесты.
func WithTarget(target string) ClientOption {
	return func(o *clientOptions) { o.target = target }
}

// WithDialOptions добавляет опции grpc.NewClient; заданные здесь учётные
// данные транспорта заменяют соединение без TLS по умолчанию.
func WithDialOptions(opts ...grpc.DialOption) ClientOption {
	return func(o *clientOptions) { o.dial = append(o.dial, opts...) }
}

// NewClient создаёт подключение к соседу по имени сервиса, объявленному в
// зависимостях. Исходящие вызовы попадают в логи, метрики и трассы obs, трасса
// продолжается у соседа. Как и grpc.NewClient, соединение устанавливается
// лениво; закрывает его вызывающий.
func NewClient(obs observability.Observer, service string, opts ...ClientOption) (*grpc.ClientConn, error) {
	o := &clientOptions{}
	for _, opt := range opts {
		opt(o)
	}

	target, err := o.resolveTarget(service)
	if err != nil {
		return nil, err
	}

	interceptor := observabilitygrpc.NewInterceptor(obs)
	dial := []grpc.DialOption{
		// Внутри кластера сосед доступен без TLS: адрес платформы — http://.
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithChainUnaryInterceptor(interceptor.UnaryClientInterceptor()),
		grpc.WithChainStreamInterceptor(interceptor.StreamClientInterceptor()),
	}
	conn, err := grpc.NewClient(target, append(dial, o.dial...)...)
	if err != nil {
		return nil, fmt.Errorf("stapelgrpc: client to %s: %w", service, err)
	}
	return conn, nil
}

func (o *clientOptions) resolveTarget(service string) (string, error) {
	if o.target != "" {
		return o.target, nil
	}
	variable := stapel.ServiceVariable(service, o.process)
	raw, err := stapel.Lookup(variable)
	if err != nil {
		return "", err
	}
	return targetFromURL(variable, raw)
}

// targetFromURL превращает адрес платформы «http://хост:порт» в цель gRPC.
func targetFromURL(variable, raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return "", fmt.Errorf("stapelgrpc: %s=%q — expected an address of the form http://host:port", variable, raw)
	}
	return u.Host, nil
}
