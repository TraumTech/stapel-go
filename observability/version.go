package observability

import (
	"runtime/debug"
	"strings"
)

// modulePath — путь модуля observability (директива module в go.mod).
// По нему версия библиотеки ищется в build info итогового бинарника.
const modulePath = "github.com/TraumTech/stapel-go/observability"

// sdkPrefix — общий префикс путей сабмодулей (observability/pgx и т.д.).
// Каждый сабмодуль — отдельный Go-модуль со своим тегом версии.
const sdkPrefix = modulePath + "/"

// rootModuleName — имя корневого модуля в наборе SDKVersions.
const rootModuleName = "observability"

// versionUnknown возвращается, когда версию определить не удалось:
// бинарник собран без модульной информации либо библиотека подключена
// через replace/go.work (локальная разработка) — тега в этом случае нет.
const versionUnknown = "unknown"

// Version возвращает версию библиотеки observability (git-тег вида v0.9.7),
// зашитую компилятором Go в build info бинарника, который её импортирует.
//
// Значение берётся из модульной информации сборки и не требует ldflags или
// кодогенерации: Go записывает версии всех модулей-зависимостей из go.mod.
// При локальной сборке через replace/go.work вернётся "unknown".
func Version() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return versionUnknown
	}

	// Если observability и есть собираемый main-модуль.
	if info.Main.Path == modulePath && info.Main.Version != "" {
		return info.Main.Version
	}

	// Обычный случай: observability подключён как зависимость.
	for _, dep := range info.Deps {
		if dep.Path == modulePath && dep.Version != "" {
			return dep.Version
		}
	}

	return versionUnknown
}

// SDKVersions возвращает версии подключённых модулей observability, зашитые
// компилятором в build info бинарника: корневой модуль под именем
// "observability" и каждый используемый SDK-сабмодуль под своим именем
// (например, "pgx").
//
// В набор попадают только реально слинкованные с бинарником модули, поэтому
// кардинальность ограничена тем, что приложение действительно импортирует.
// Модули, версию которых определить не удалось (локальная сборка через
// replace/go.work либо сборка без модульной информации), в набор не входят —
// при такой сборке результат может быть пустым.
func SDKVersions() map[string]string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return nil
	}

	out := make(map[string]string)

	add := func(path, version string) {
		if version == "" {
			return
		}
		switch {
		case path == modulePath:
			out[rootModuleName] = version
		case strings.HasPrefix(path, sdkPrefix):
			out[path[len(sdkPrefix):]] = version
		}
	}

	// Main покрывает случай, когда собирается сам репозиторий observability.
	add(info.Main.Path, info.Main.Version)
	for _, dep := range info.Deps {
		add(dep.Path, dep.Version)
	}

	return out
}
