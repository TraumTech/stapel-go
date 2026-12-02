package observabilityhttp

import (
	"net/http"
)

// headerCarrier адаптирует http.Header к интерфейсу observability.TextMapCarrier.
type headerCarrier http.Header

func (hc headerCarrier) Get(key string) string { return http.Header(hc).Get(key) }
func (hc headerCarrier) Set(key, value string) { http.Header(hc).Set(key, value) }
func (hc headerCarrier) Keys() []string {
	keys := make([]string, 0, len(hc))
	for k := range hc {
		keys = append(keys, k)
	}
	return keys
}
