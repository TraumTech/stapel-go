package observabilityhttp

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestMaskPathSegments(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{"числовой ID", "/users/12345", "/users/:id"},
		{"UUID", "/bookings/3f2a0c9e-1b4d-4e6f-8a2b-9c0d1e2f3a4b", "/bookings/:id"},
		{"hex-хэш", "/traces/a1b2c3d4e5f60718", "/traces/:id"},
		{"несколько ID", "/users/42/orders/77", "/users/:id/orders/:id"},
		{"без ID", "/api/users/profile", "/api/users/profile"},
		{"версия API не маскируется", "/v1/users", "/v1/users"},
		{"короткий hex не маскируется", "/api/cafe", "/api/cafe"},
		{"слово из hex-букв не маскируется", "/api/feed", "/api/feed"},
		{"корень", "/", "/"},
		{"пустой путь", "", ""},
		{"trailing slash", "/users/42/", "/users/:id/"},
		{"невалидный UUID", "/x/3f2a0c9e-1b4d-4e6f-8a2b-9c0d1e2f3a4z", "/x/3f2a0c9e-1b4d-4e6f-8a2b-9c0d1e2f3a4z"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, maskPathSegments(tt.in))
		})
	}
}
