package observability

import "context"

// ControllerPanicsMetric — имя счётчика паник, перехваченных recovery-обёртками
// в «контроллерах»: HTTP-/gRPC-обработчиках и Kafka-консьюмерах. Это сквозная
// метрика, общая для всех SDK, поэтому имя и набор лейблов заданы здесь.
//
// Имя намеренно специфично («controller»): источник всегда известен и описан
// лейблами component/method. Под будущие паники без такого контекста (например,
// в фоновых горутинах) остаётся свободным более общее имя.
const ControllerPanicsMetric = "controller_panics_recovered_total"

// Лейблы ControllerPanicsMetric: controller — тип контроллера (http/grpc/kafka),
// method — конкретный контроллер (HTTP-роут / gRPC-метод / Kafka-топик).
//
// Лейбл назван controller, а не component: «component» уже занят полем логов и
// trace-атрибутом из Observer.WithComponent, и одноимённый лейбл с другим
// смыслом путал бы.
const (
	LabelController = "controller"
	LabelMethod     = "method"
)

// NewControllerPanicsCounter создаёт счётчик паник контроллеров. Имя и лейблы
// одинаковы во всех SDK; get-or-create в реализации Metrics дедуплицирует
// регистрацию на общем registerer, а тип контроллера различается лейблом controller.
func NewControllerPanicsCounter(m Metrics) Counter {
	return m.Counter(ControllerPanicsMetric,
		WithHelp("Количество паник, перехваченных recovery в контроллерах (HTTP/gRPC-обработчики, Kafka-консьюмеры)"),
		WithLabels(LabelController, LabelMethod),
	)
}

// RecordControllerPanic инкрементирует счётчик паник контроллеров.
// controller — тип контроллера (http/grpc/kafka), method — роут/метод/топик.
func RecordControllerPanic(ctx context.Context, c Counter, controller, method string) {
	c.Inc(ctx,
		KeyValue{Key: LabelController, Value: controller},
		KeyValue{Key: LabelMethod, Value: method},
	)
}
