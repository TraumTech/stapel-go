package observability

import "time"

// Field — типизированная пара ключ-значение для структурированного логирования и трассировки.
type Field interface {
	Key() string
	Value() any
}

type field struct {
	key   string
	value any
}

func (f field) Key() string { return f.key }
func (f field) Value() any  { return f.value }

func String(key, val string) Field                 { return field{key: key, value: val} }
func Int(key string, val int) Field                { return field{key: key, value: val} }
func Int64(key string, val int64) Field            { return field{key: key, value: val} }
func Float64(key string, val float64) Field        { return field{key: key, value: val} }
func Bool(key string, val bool) Field              { return field{key: key, value: val} }
func Err(err error) Field                          { return field{key: "error", value: err} }
func Duration(key string, val time.Duration) Field { return field{key: key, value: val} }
func Any(key string, val any) Field                { return field{key: key, value: val} }
