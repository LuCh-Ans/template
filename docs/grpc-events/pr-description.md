## ЛР4: gRPC и события

Добавлены пять методов TripService поверх общих с HTTP usecase, gRPC Push,
публикация TripCompletedEvent, consumer CreateTripCommand, inbox и DLQ.
Consumer вручную коммитит оффсеты после обработки/подтверждённой записи в DLQ,
распознаёт дубли command_id, независимо обрабатывает партиции с ограниченным
параллелизмом и завершает текущее сообщение при shutdown.

В README описаны контракты, env, маппинг ошибок, схема обработки команд и окно
потери события между коммитом PostgreSQL и публикацией. Изменения create/finish/saveposition
usecase относятся к inbox, публикации событий и уведомлениям подписок после коммита; перевод Push на gRPC не менял
интерфейс RequestPosition и логику worker pool.

Проверки: генерация, линтер, unit- и интеграционные тесты дважды с -race;
настоящий Kafka/PostgreSQL, дубли, DLQ, перезапуск, лаг и продолжение быстрой
партиции при заблокированной соседней. Дополнительно выполнена живая проверка
всех пяти gRPC-методов, HTTP и телеметрии.

Результаты: [протокол проверки](https://github.com/LuCh-Ans/template/blob/homework/04/docs/grpc-events/verification.md).
В живом сценарии commands: ok=2, duplicate=1, dlq=1; lag=0;
четыре созданные поездки завершены, events.published{result="ok"}=4.

### DLQ

После отправки файлов в homework/04 изображение ниже будет доступно по ссылке:

![DLQ в Redpanda Console](https://raw.githubusercontent.com/LuCh-Ans/template/homework/04/docs/grpc-events/dlq.jpg)

### Дополнительное задание: сквозная трассировка

W3C TraceContext через gRPC metadata и Kafka headers. В Jaeger подтверждена
реальная цепочка publish → consume → SQL в одном trace_id.

![Сквозной трейс](https://raw.githubusercontent.com/LuCh-Ans/template/homework/04/docs/grpc-events/jaeger.jpg)

### Дополнительное задание: WatchTripPositions

Добавлен server-streaming новых координат: несколько подписчиков, ограниченный
буфер, таймаут отправки и отключение медленного клиента с RESOURCE_EXHAUSTED.
Finish закрывает поток после сохранённых точек, shutdown закрывает подписки
до GracefulStop. Уведомления публикуются только после успешного коммита HTTP/gRPC
сохранения; добавлены тесты fan-out, отмены, медленного клиента и goleak.
