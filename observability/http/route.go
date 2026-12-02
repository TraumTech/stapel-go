package observabilityhttp

import (
	"net/http"
	"strings"
)

// requestRoute возвращает шаблон роута, по которому матчился запрос
// (http.Request.Pattern, доступный с Go 1.22+), без префикса метода.
// Используется как стабильное значение для меток метрик, полей логов и
// имён span'ов: предотвращает cardinality explosion при динамических path.
// Если запрос не совпал ни с одним роутом, возвращает "unmatched".
//
// http.ServeMux хранит в r.Pattern ровно ту строку, которую передали в
// HandleFunc, поэтому возможны два варианта:
//   - "GET /bookings/{id}" — если в регистрации был префикс метода (Go 1.22+);
//   - "/bookings/{id}" — если регистрировали без метода.
//
// Метод уже отдельно лежит в label method/поле http.method, дублировать его
// в path не нужно — поэтому при наличии пробела отрезаем всё до него.
func requestRoute(r *http.Request) string {
	p := r.Pattern
	if p == "" {
		return "unmatched"
	}
	if i := strings.IndexByte(p, ' '); i >= 0 {
		return p[i+1:]
	}
	return p
}
