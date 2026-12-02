package observabilitykafkago

import (
	"testing"

	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/assert"
)

func TestMessageCarrier(t *testing.T) {
	headers := []kafka.Header{{Key: "existing", Value: []byte("v")}}
	c := newMessageCarrier(&headers)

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
