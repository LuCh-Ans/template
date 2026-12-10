# ЛР4: проверка gRPC, Kafka и observability

Проверено на настоящем окружении `tripgo-lab-04`.
git 
## Воспроизведённые сценарии

| Сценарий | Наблюдение |
|---|---|
| Валидная CreateTripCommand | Поездка и processed_commands сохранены |
| Та же command_id повторно | Второй поездки и второй строки inbox нет; result=duplicate |
| Битый JSON | Исходное тело попало в trip.commands.v1.dlq |
| Валидная команда после битой в той же партиции | Успешно обработана; партиция не заблокирована |
| HTTP GetTrip и gRPC GetTrip | Совпадают UUID и стоимость поездки |
| HTTP FinishTrip | 200, событие присутствует в Kafka |
| gRPC FinishTrip | TRIP_STATUS_COMPLETED, событие присутствует в Kafka |
| gRPC CreateTrip, AddPosition, ListPositions | Успешные реальные вызовы по TCP; одна сохранённая координата |
| gRPC health и reflection | SERVING; TripService опубликован |
| Завершение демонстрации | Все 4 созданные поездки имеют статус completed |

Тела команд, UUID и DLQ-запись: [commands-and-dlq.json](commands-and-dlq.json).
Ответы HTTP/gRPC: [api.json](api.json). Проверка состояний БД:
[database-summary.json](database-summary.json).

В [events.json](events.json) сохранены два сообщения завершения основных поездок.
Проверены ключ trip_id, event_type=trip.completed, одинаковый event_id в теле и
заголовке, content-type=application/json. Два дополнительных завершения видны
в общем счётчике публикаций.

## Метрики Prometheus

Снимок реальных ответов Prometheus: [metrics.json](metrics.json).

| Серия Prometheus | Значение |
|---|---|
| tripgo_commands_consumed_total{result="ok"} | 2 |
| tripgo_commands_consumed_total{result="duplicate"} | 1 |
| tripgo_commands_consumed_total{result="dlq"} | 1 |
| tripgo_consumer_lag | 0 |
| tripgo_events_published_total{result="ok"} | 4 |
| tripgo_trips_created_total | 4 |
| tripgo_trips_completed_total | 4 |
| tripgo_positions_saved_total | 1 |

Также присутствуют rpc_server_duration_seconds для всех пяти методов TripService,
rpc_client_duration_seconds для SendPush и messaging_publish_duration_seconds
для событий и DLQ. Имена в Prometheus содержат подчёркивания и суффиксы единиц;
в коде используются имена OpenTelemetry из каталога курса.

Для ускорения проверки только процесс приложения запускался с
POSITION_CHECK_INTERVAL=1s, POSITION_STALE_AFTER=2s, POSITION_WORKERS=1 и
OTEL_METRIC_EXPORT_INTERVAL=1000. Эти переопределения не записывались в .env.
Push-запросы завершились успешно и видны в метриках. Живые отказы брокера и Push
в этой демонстрации не инъецировались; соответствующие ветки проверены тестами.

## Сквозная трассировка через настоящий Kafka

Trace ID: `3c1300dfeeccd4221db1399e99c6ea46`.

[Открыть в Jaeger](http://localhost:24686/trace/3c1300dfeeccd4221db1399e99c6ea46). В одном trace_id видны:

`publish → consume → BEGIN → INSERT processed_commands → INSERT trips → INSERT trip_status_history → COMMIT`.

Проверены ссылки parent/child: consume — потомок publish, SQL-спаны — потомки
consume. Publisher команды — временный проверочный клиент lab4-verifier,
сервис поездок — trip-service. Клиент передал стандартный W3C traceparent через
заголовок Kafka; trace_id не передавался полем JSON. Это реальная проверка
дополнительного задания со сквозной трассировкой, без замены SQL моками.

Полные ответы Jaeger для валидной команды, дубля, ошибки и следующей команды:
[traces.json](traces.json). Коррелирующие JSON-логи: [log-correlation.jsonl](log-correlation.jsonl).

![Сквозной трейс publish, consume и PostgreSQL](jaeger.jpg)

## DLQ для описания PR

На скриншоте видны исходное битое тело и заголовки dlq.reason, dlq.error,
dlq.original_topic, dlq.original_partition, dlq.original_offset, dlq.occurred_at.
В исходном топике сообщение имело offset 2, в DLQ — offset 0: это разные логи.

![Сообщение DLQ в Redpanda Console](dlq.jpg)

Для повторения руками: запустить `make run`, открыть Redpanda Console по адресу
из `tripgoctl connect`, отправить в trip.commands.v1 валидную команду из README
с ключом driver_id, повторить её без изменения command_id, затем отправить
битый JSON и следующую валидную команду со свободным водителем. Проверить inbox,
DLQ и лаг группы trip-service. Для нового сквозного трейса нужен producer,
который экспортирует publish-спан и внедряет W3C контекст в заголовки Kafka;
сама Console publish-спан в Jaeger не создаёт.

Во время описанной выше живой проверки WatchTripPositions ещё не был реализован.
Теперь метод добавлен; его поведение отдельно проверяется streaming-тестами
и интеграционными тестами контейнера. Проверочный процесс приложения
после сохранения подтверждений остановлен штатным SIGINT; окружение курса
остаётся доступно. Демонстрационные данные сохранены для проверки скриншотов.

Штатная остановка подтверждена JSON-логами: [shutdown.jsonl](shutdown.jsonl).
После неё порты приложения 8080 и 9091 закрыты.
