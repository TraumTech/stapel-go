package observabilityfranzgo

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestRecordCarrier(t *testing.T) {
	headers := []kgo.RecordHeader{{Key: "existing", Value: []byte("v")}}
	c := newRecordCarrier(&headers)

	assert.Equal(t, "v", c.Get("existing"))
	assert.Equal(t, "", c.Get("missing"))

	// Set добавляет новый заголовок.
	c.Set("traceparent", "abc")
	assert.Equal(t, "abc", c.Get("traceparent"))

	// Set перезаписывает существующий, не дублируя.
	c.Set("existing", "v2")
	assert.Equal(t, "v2", c.Get("existing"))
	assert.Len(t, headers, 2)

	assert.ElementsMatch(t, []string{"existing", "traceparent"}, c.Keys())
}
