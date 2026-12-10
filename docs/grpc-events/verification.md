# ЛР4: подтверждения проверки

Скриншоты получены на настоящем окружении `tripgo-lab-04`.
В живом сценарии валидная команда создала поездку, повторный `command_id`
не создал дубль, битый JSON попал в DLQ, а следующая команда в той же
партиции обработалась. Лаг группы после обработки равнялся нулю.

## DLQ

Скриншот для описания PR: исходное битое сообщение и обязательные заголовки
`dlq.reason`, `dlq.error`, `dlq.original_topic`, `dlq.original_partition`,
`dlq.original_offset`, `dlq.occurred_at`.

![Сообщение DLQ в Redpanda Console](dlq.jpg)

## Сквозная трассировка

В одном trace_id `3c1300dfeeccd4221db1399e99c6ea46` проверена цепочка:

`publish → consume → BEGIN → INSERT processed_commands → INSERT trips → INSERT trip_status_history → COMMIT`.

Команду публиковал временный проверочный клиент `lab4-verifier`, обрабатывал
`trip-service`. Контекст передавался стандартным W3C TraceContext через Kafka
headers; `consume` продолжает `publish`, реальные SQL-спаны — потомки `consume`.
Redpanda Console сама не экспортирует producer-спан: для повторения такого
трейса нужен producer с экспортом спанов и внедрением W3C-контекста.

![Сквозной трейс publish, consume и PostgreSQL](jaeger.jpg)

## WatchTripPositions

Тесты проверяют нескольких подписчиков, доставку координаты после коммита,
отключение медленного клиента, закрытие при finish, отмене клиента и shutdown,
а также отсутствие утечек через `goleak`. Интеграционные тесты используют
PostgreSQL и общие HTTP/gRPC usecase. Эти проверки добавлены после снятия
скриншотов выше; скриншоты не показывают работу streaming-метода.

Команды запуска и конфигурация описаны в [README](../../README.md).
