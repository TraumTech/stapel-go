package observabilityhttp

import (
	"context"
	"strings"
)

type pathLabelCtxKey struct{}

// WithPathLabel возвращает контекст с явным значением лейбла path для
// клиентских метрик и имени спана исходящего запроса. Используйте, когда
// известен шаблон маршрута внешнего API:
//
//	ctx = observabilityhttp.WithPathLabel(ctx, "/bookings/{uuid}")
//	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
//
// Без него Transport маскирует ID-подобные сегменты пути — см. maskPathSegments.
// На лог-поле http.path не влияет: туда всегда пишется исходный путь.
func WithPathLabel(ctx context.Context, label string) context.Context {
	return context.WithValue(ctx, pathLabelCtxKey{}, label)
}

// pathLabelFromCtx возвращает лейбл пути, заданный через WithPathLabel,
// или пустую строку.
func pathLabelFromCtx(ctx context.Context) string {
	s, _ := ctx.Value(pathLabelCtxKey{}).(string)
	return s
}

// maskPathSegments заменяет ID-подобные сегменты пути на ":id", ограничивая
// кардинальность лейбла path и имён спанов:
//
//	/bookings/42/items/3f2a0c9e-...-7b1d → /bookings/:id/items/:id
//
// ID-подобными считаются сегменты из одних цифр, UUID и hex-строки
// от 16 символов (хэши, trace id и т.п.).
func maskPathSegments(path string) string {
	segments := strings.Split(path, "/")
	changed := false
	for i, s := range segments {
		if isIDLikeSegment(s) {
			segments[i] = ":id"
			changed = true
		}
	}
	if !changed {
		return path
	}
	return strings.Join(segments, "/")
}

func isIDLikeSegment(s string) bool {
	switch {
	case s == "":
		return false
	case isDigits(s):
		return true
	case isUUID(s):
		return true
	case len(s) >= 16 && isHex(s):
		return true
	}
	return false
}

func isDigits(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func isUUID(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i := 0; i < len(s); i++ {
		switch i {
		case 8, 13, 18, 23:
			if s[i] != '-' {
				return false
			}
		default:
			if !isHexByte(s[i]) {
				return false
			}
		}
	}
	return true
}

func isHex(s string) bool {
	for i := 0; i < len(s); i++ {
		if !isHexByte(s[i]) {
			return false
		}
	}
	return true
}

func isHexByte(c byte) bool {
	return c >= '0' && c <= '9' || c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F'
}
