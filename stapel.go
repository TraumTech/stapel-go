// Package stapel — договор между платформой Stapel и процессом сервиса:
// переменные, которые выкатка кладёт в под. Пакет зависит только от
// стандартной библиотеки; подключения по этим переменным собирают подмодули.
package stapel

import (
	"fmt"
	"os"
	"strings"
)

const (
	EnvService     = "STAPEL_SERVICE"
	EnvEnvironment = "STAPEL_ENVIRONMENT"
	EnvCluster     = "STAPEL_CLUSTER"
	EnvNamespace   = "STAPEL_NAMESPACE"
	EnvNode        = "STAPEL_NODE"
	EnvPod         = "STAPEL_POD"
)

// Runtime — координаты выкатки процесса. Вне платформы (локальный запуск, CI)
// поля пусты.
type Runtime struct {
	Service     string
	Environment string
	Cluster     string
	Namespace   string
	Node        string
	Pod         string
}

func FromEnv() Runtime {
	return Runtime{
		Service:     platformEnv(EnvService),
		Environment: platformEnv(EnvEnvironment),
		Cluster:     platformEnv(EnvCluster),
		Namespace:   platformEnv(EnvNamespace),
		Node:        platformEnv(EnvNode),
		Pod:         platformEnv(EnvPod),
	}
}

// Deployed — процесс выкатан платформой: под есть только у него.
func (r Runtime) Deployed() bool {
	return r.Pod != ""
}

// platformEnv при отсутствии переменной читает прежнее имя PAAS_*, которое
// платформа кладёт рядом до конца перехода (TRA-577).
func platformEnv(name string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return os.Getenv("PAAS_" + strings.TrimPrefix(name, "STAPEL_"))
}

// MissingVariableError — платформа не выдала ресурс, которого ждёт сервис:
// он не объявлен в файле сервиса либо процесс запущен вне платформы.
type MissingVariableError struct {
	Name string
}

func (e *MissingVariableError) Error() string {
	return fmt.Sprintf("stapel: переменная %s не задана", e.Name)
}

// Lookup возвращает значение переменной или MissingVariableError.
func Lookup(name string) (string, error) {
	if v := os.Getenv(name); v != "" {
		return v, nil
	}
	return "", &MissingVariableError{Name: name}
}

// PostgresVariable — имя переменной с доступом к базе сервиса:
// POSTGRES_<ИМЯ>_URL, у безымянной базы — POSTGRES_URL.
func PostgresVariable(database string) string {
	if database == "" {
		return "POSTGRES_URL"
	}
	return "POSTGRES_" + envName(database) + "_URL"
}

// ServiceVariable — имя переменной с адресом соседа: <СОСЕД>_URL, у соседа с
// несколькими слушающими процессами — <СОСЕД>_<ПРОЦЕСС>_URL.
func ServiceVariable(service, process string) string {
	if process == "" {
		return envName(service) + "_URL"
	}
	return envName(service) + "_" + envName(process) + "_URL"
}

func envName(kebab string) string {
	return strings.ToUpper(strings.ReplaceAll(kebab, "-", "_"))
}
