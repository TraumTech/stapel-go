package observabilitykafkago

import (
	"github.com/segmentio/kafka-go"

	"github.com/TraumTech/stapel-go/observability"
)

// messageCarrier адаптирует заголовки Kafka-сообщения к
// observability.TextMapCarrier, позволяя Propagator'у инжектить trace-контекст
// в исходящие сообщения и извлекать его из входящих.
type messageCarrier struct {
	headers *[]kafka.Header
}

func newMessageCarrier(headers *[]kafka.Header) messageCarrier {
	return messageCarrier{headers: headers}
}

func (c messageCarrier) Get(key string) string {
	for _, h := range *c.headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

func (c messageCarrier) Set(key, value string) {
	for i := range *c.headers {
		if (*c.headers)[i].Key == key {
			(*c.headers)[i].Value = []byte(value)
			return
		}
	}
	*c.headers = append(*c.headers, kafka.Header{Key: key, Value: []byte(value)})
}

func (c messageCarrier) Keys() []string {
	keys := make([]string, len(*c.headers))
	for i, h := range *c.headers {
		keys[i] = h.Key
	}
	return keys
}

// Compile-time check: messageCarrier implements observability.TextMapCarrier.
var _ observability.TextMapCarrier = messageCarrier{}
