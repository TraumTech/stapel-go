// Package observabilitysentry направляет ошибки и хлебные крошки из логов
// observability.Logger в Sentry.
//
// Интеграция реализована декоратором логгера WrapLogger, который оборачивает
// базовый observability.Logger и на каждое событие логирования:
//
//   - уровень >= CaptureLevel (по умолчанию Error) — отправляет событие в Sentry
//     (CaptureException, если в полях есть error, иначе CaptureMessage);
//   - уровень >= BreadcrumbLevel (по умолчанию Info) и < CaptureLevel — добавляет
//     хлебную крошку (breadcrumb), которая прикрепится к следующему событию.
//
// Декоратор ставится самым внутренним в цепочке логгеров, поэтому видит весь
// обогащённый контекст (service, environment, component, trace_id,
// correlation_id, request_id и т.д.) и сам объект ошибки.
//
// Hub берётся из контекста (sentry.GetHubFromContext) с фолбэком на
// sentry.CurrentHub() — это позволяет per-request scope, выставленный
// middleware, работать прозрачно. Если Sentry не инициализирован
// (sentry.Init не вызван или пустой DSN), декоратор работает как pass-through.
//
// Имя пакета совпадает с именем директории — потребителям не нужны
// import-алиасы.
package observabilitysentry
