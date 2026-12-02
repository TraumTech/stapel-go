package observabilityfranzgo

import (
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/TraumTech/stapel-go/observability"
)

// recordCarrier адаптирует заголовки Kafka-записи к observability.TextMapCarrier,
// позволяя Propagator'у инжектить trace-контекст в исходящие записи и извлекать
// его из входящих.
type recordCarrier struct {
	headers *[]kgo.RecordHeader
}

func newRecordCarrier(headers *[]kgo.RecordHeader) recordCarrier {
	return recordCarrier{headers: headers}
}

func (c recordCarrier) Get(key string) string {
	for _, h := range *c.headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

func (c recordCarrier) Set(key, value string) {
	for i := range *c.headers {
		if (*c.headers)[i].Key == key {
			(*c.headers)[i].Value = []byte(value)
			return
		}
	}
	*c.headers = append(*c.headers, kgo.RecordHeader{Key: key, Value: []byte(value)})
}

func (c recordCarrier) Keys() []string {
	keys := make([]string, len(*c.headers))
	for i, h := range *c.headers {
		keys[i] = h.Key
	}
	return keys
}

// Compile-time check: recordCarrier implements observability.TextMapCarrier.
var _ observability.TextMapCarrier = recordCarrier{}
