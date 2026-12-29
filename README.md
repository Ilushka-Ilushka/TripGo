# TripGo — лабораторная работа 04

Сервис поездок и маршрутов на Go 1.24.4: HTTP и gRPC над общими usecase,
PostgreSQL, фоновые запросы координат через gRPC Push Service, Kafka-команды
с inbox и события завершения. Модуль `github.com/Ilushka-Ilushka/TripGo`.

## Презентация и защита

- [Презентация TripGo](docs/defence/TripGo.pptx)
- [План демонстрации и вопросы](docs/defence/Walkthrough.md)
- [Сценарий живого показа](docs/defence/demo.py): `python3 docs/defence/demo.py --port 8080`.

В `main` объединены лабораторные работы 1–4 (PR #1–#4). Разделы презентации
об outbox и повторных попытках относятся к отдельной ветке `homework/05`;
код ЛР5 в `main` не включён.

## Запуск и проверка

Нужны Go 1.24.4+, make, tripgoctl и окружение Docker/Kubernetes курса.
`golangci-lint` — v2, собранный Go 1.24+ (проверено v2.4.0).

```sh
tripgoctl cluster start
tripgoctl environment start
tripgoctl connect
make migrate
make run
```

Окружение ЛР4 включает PostgreSQL, observability, Push Service и Redpanda.
Make задаёт локальные defaults, не заменяя экспортированные значения, затем
читает `.env` от tripgoctl. Явные аргументы make имеют наивысший приоритет.
Не заменяйте адреса из `.env` примерами. При запуске без Make экспортируйте
переменные самостоятельно; приложение не читает dotenv. Миграции запускаются
отдельно, сервис схему не меняет. Недоступность БД или неверный конфиг — ошибка
старта; недоступность брокера/коллектора не отключает HTTP и gRPC.

```sh
make build
make generate             # OpenAPI + protobuf + соседние gomock-файлы
make lint                 # обязательный набор линтеров, gofumpt/gci, depguard
make test                 # -race -count=2, покрытие каждого пакета и итог
make test-integration     # -race -count=2, реальные PostgreSQL и брокер
make migrate-down         # откат последней миграции: inbox ЛР4
```

Для интеграционных тестов экспортируйте `TEST_DATABASE_URL` отдельной БД с
применёнными миграциями и `BROKER_BROKERS` тестового брокера:

```sh
make migrate DATABASE_URL="$TEST_DATABASE_URL"
TEST_DATABASE_URL="$TEST_DATABASE_URL" BROKER_BROKERS="$BROKER_BROKERS" make test-integration
```

Тесты отделены тегом `integration`, создают уникальные UUID/топики/группы и удаляют
только свои данные. Без broker env пропускается broker→DB тест, но не проверки
репозитория. Unit-тесты не требуют внешних сервисов: gomock генерируется через
`go:generate` в соседние `mocks_test.go`, OTel проверяется in-memory reader/exporter.
Проверяются конкурентные создания/завершения, rollback поездки и истории, позиции,
вложенные транзакции, конкурентные повторы inbox и отсутствие ложной метрики после
rollback. Broker→DB тест проверяет валидную команду, дубль, битый JSON и следующую
валидную команду, DLQ и durable offset. Минимум покрытия domain/usecase — 50%,
актуальные проценты печатает `make test`. Кеши и coverage лежат в `.cache/`.

### Воспроизводимая генерация

Go-инструменты закреплены в `go.mod`: oapi-codegen, goose, protoc-gen-go 1.36.6 и
protoc-gen-go-grpc 1.5.1. Make автоматически загружает protoc 29.3 для Linux x86_64
с проверкой SHA-256; нужны curl, sha256sum, unzip. На других платформах установите
protoc 29.3 со стандартными include-файлами:

```sh
make generate PROTOC="$(command -v protoc)" # при необходимости PROTO_INCLUDE=/path/to/include
```

Генерируются оба proto-файла. Неизменяемый опубликованный `push.proto` скопирован
из курса; mapping параметрами protoc перенаправляет Go-импорты в
`internal/generated`, не меняя опубликованную схему. JSON/OpenAPI-контракты курса
не редактируются. Зависимости franz-go 1.18.1, OTel 1.35/otelgrpc 0.60, gRPC 1.72.2
совместимы с Go 1.24; генерация не устанавливает latest-версии.

## Конфигурация

Обязательные env перечислены ниже. `SERVICE_VERSION` по умолчанию dev;
`OTEL_TRACES_SAMPLER_ARG` нужен для ratio-сэмплеров. Полный безопасный пример —
`.env.example`. Все длительности положительные, размеры очередей/порций больше 0.

| Переменная | Назначение / локальный пример |
|---|---|
| `HTTP_ADDR`, `GRPC_ADDR` | listener: `:8080`, `:9091` |
| `LOG_LEVEL` | slog: `info` |
| `SHUTDOWN_TIMEOUT` | общий бюджет: `10s` |
| `HTTP_READ_TIMEOUT`, `HTTP_READ_HEADER_TIMEOUT` | `10s`, `3s` |
| `HTTP_WRITE_TIMEOUT`, `HTTP_IDLE_TIMEOUT` | `15s`, `60s` |
| `DATABASE_URL` | DSN из connect |
| `DATABASE_MAX_CONNS`, `DATABASE_MIN_CONNS` | `10`, `2`; min ≤ max, max > 0 |
| `DATABASE_MAX_CONN_LIFETIME` | `30m` |
| `DATABASE_CONNECT_TIMEOUT`, `DATABASE_QUERY_TIMEOUT` | `5s`, `3s` (последний также бюджет транзакции) |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | коллектор из connect |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | `grpc` / `http/protobuf` |
| `OTEL_TRACES_SAMPLER`, `OTEL_TRACES_SAMPLER_ARG` | `parentbased_always_on`, `1` |
| `SERVICE_VERSION` | версия OTel resource, `dev` |
| `POSITION_CHECK_INTERVAL`, `POSITION_STALE_AFTER` | `30s`, `60s` |
| `POSITION_WORKERS`, `POSITION_QUEUE_SIZE`, `POSITION_SCAN_BATCH_SIZE` | `4`, `100`, `100` |
| `PUSH_GRPC_ADDR`, `PUSH_REQUEST_TIMEOUT` | адрес из connect, `1s` |
| `BROKER_BROKERS` | брокеры через запятую из connect |
| `TRIP_EVENTS_TOPIC`, `TRIP_COMMANDS_TOPIC`, `TRIP_COMMANDS_DLQ_TOPIC` | `trip.events.v1`, `trip.commands.v1`, `trip.commands.v1.dlq` |
| `CONSUMER_GROUP` | `trip-service` |
| `BROKER_PUBLISH_TIMEOUT`, `BROKER_COMMIT_TIMEOUT`, `BROKER_POLL_TIMEOUT` | `2s`, `2s`, `1s` |
| `BROKER_LAG_INTERVAL` | период измерения отставания: `5s` |
| `BROKER_MAX_PARTITIONS`, `BROKER_MAX_POLL_RECORDS` | максимум параллельных партиций и порция: `4`, `100` |

`SIGINT` и `SIGTERM` запускают один shutdown: закрыть оба транспорта, выполнить
`GracefulStop` и доработать HTTP-запросы; прекратить polling и доработать текущие
команды; остановить сканер, дать воркерам разобрать очередь, закрыть клиентов,
телеметрию и пул БД. Все этапы делят deadline. При его исчерпании HTTP/gRPC и
текущие фоновые вызовы отменяются принудительно. Бюджет flush брокера/телеметрии —
не больше секунды и четверти остатка, чтобы необязательный сервис не лишил пул
времени закрыться. Ошибка flush — Warn/потеря буфера, не ошибка завершения.
Метрики останавливаются до пула, так как gauge читает БД.

## HTTP и gRPC

| HTTP | gRPC `tripgo.trip.v1.TripService` |
|---|---|
| POST `/api/v1/trips` → 201 + Location | `CreateTrip` |
| GET `/api/v1/trips/{tripId}` | `GetTrip` |
| POST `/api/v1/trips/{tripId}/finish` | `FinishTrip` |
| POST `/api/v1/trips/{tripId}/positions` → 201 | `AddPosition` |
| GET `/api/v1/trips/{tripId}/positions` → `{"positions":[]}` | `ListPositions` |

HTTP остаётся. gRPC включает recover, логирование, трассировку и метрики, health
и reflection. Proto-конвертация и единый gRPC-маппер не проникают в домен.

| Доменная ошибка | gRPC | HTTP |
|---|---|---|
| валидация | INVALID_ARGUMENT | 400 invalid_request |
| поездка не найдена | NOT_FOUND | 404 trip_not_found |
| поездка завершена | FAILED_PRECONDITION | 409 trip_completed |
| водитель занят | ALREADY_EXISTS | 409 driver_busy |
| внутренняя | INTERNAL без деталей | 500 internal_error |

```sh
grpcurl -plaintext localhost:9091 list
grpcurl -plaintext -d '{"trip_id":"YOUR_TRIP_ID"}' localhost:9091 tripgo.trip.v1.TripService/GetTrip
```

UUID user/driver не нулевые, цена — неотрицательное int64, координаты — диапазоны
[-90,90]/[-180,180]. Время позиции — не более минуты впереди сервера. HTTP строго
проверяет обязательные/неизвестные поля и лимит 1 MiB; ошибки RFC9457 в
application/problem+json без SQL/внутреннего текста. GET /health не ходит в БД,
GET /ready ограниченно проверяет её (503 при недоступности).
Маршрут доступен после завершения, отсортирован по (recorded_at,id). Запись точки
и GREATEST(last_position_at,recorded_at) атомарны с блокировкой той же строки, что
использует finish. Запоздалые точки не сдвигают freshness назад. Время в UTC с
микросекундами до записи, поэтому JSON команды совпадает с последующим GET.

## Фоновые запросы координат

Сканер по тикеру выбирает только active-поездки с устаревшим
COALESCE(last_position_at,started_at), порциями по (last_seen_at,id), без OFFSET.
Миграция 4 создаёт частичный индекс CONCURRENTLY вне транзакции:
[EXPLAIN-скрипт](docs/lab03/explain.sql), [оба плана](docs/lab03/explain.txt).
Очередь ограниченная и приоритетная: самая давняя поездка обслуживается первой;
при переполнении более давняя вытесняет самую свежую, иначе отклоняется новая.
Сканер пишет Warn/dropped и прекращает обход при переполнении. Одновременный
повтор одной поездки не допускается, после commit точки/finish задача отменяется.
Доставленный пуш отозвать нельзя; дедупликация действует в пределах процесса.
Без новой точки поездка снова подходит на следующем тике. Отправка без ретраев.

Push-гейтвей теперь использует один переиспользуемый gRPC channel, вызов SendPush
с таймаутом PUSH_REQUEST_TIMEOUT. RequestPosition(ctx, model.StaleTrip) не изменён:
воркеры и их тесты остались прежними. HTTP-реализация удалена, PUSH_HTTP_URL больше
не требуется. UNAVAILABLE/DEADLINE_EXCEEDED/RESOURCE_EXHAUSTED различаются в логах
и rpc.client.duration. [Нагрузочная проверка ЛР3](docs/lab03/load.md): при задержке
заглушки 500 мс 400 запросов чтения вернули 200, p95 0,928 мс на loopback.

## Kafka: события, inbox, DLQ

[Контракты JSON и примеры](contracts/events/README.md).

| Топик | Ключ | Назначение |
|---|---|---|
| trip.events.v1 | trip_id | JSON TripCompletedEvent |
| trip.commands.v1 | driver_id | JSON CreateTripCommand |
| trip.commands.v1.dlq | исходный ключ | исходное сообщение с диагностикой |

Событие: event_id, event_type=trip.completed, trip_id, user_id, driver_id, price,
started_at, finished_at, occurred_at. Headers event_type, event_id (тот же UUID,
что в JSON), content-type=application/json. UUID генерируется один раз после
commit. Publisher ждёт broker ack с таймаутом. Ошибка логируется Error и даёт
tripgo.events.published{result=error}, но не откатывает поездку: HTTP 200/gRPC success.

**Где теряется событие:** процесс может упасть после commit до публикации;
брокер может быть недоступен/не подтвердить запись до deadline. Outbox и ретраи
приложения в ЛР4 отсутствуют. Commit БД не гарантирует доставку события; после
таймаута исход публикации может быть неопределённым.

Группа trip-service отключает autocommit. Команды одного водителя идут в одну
партицию, внутри неё строго по порядку; разные партиции обрабатываются независимо
с ограниченным параллелизмом и конечной порцией polling.

```text
JSON → валидация → TxManager: advisory xact lock(command_id) → inbox lookup
  ├ уже обработан → duplicate, без новой поездки
  └ новый → общий create usecase → trip + history + processed_commands → commit
→ manual offset commit
любая ошибка → подтверждённая публикация в DLQ → manual offset commit
ошибка DLQ/commit → не двигать offset, переподключиться с durable offset
```

Неизвестные поля команды игнорируются для совместимости. Отсутствие/null, неверные
типы и несколько JSON-документов не принимаются: цена/координата 0 валидны,
отсутствующие цена/координата — нет. Новый command_id для занятого водителя —
ошибка и DLQ, а тот же command_id — штатный duplicate.

Inbox — processed_commands (миграция 5). trip_id — FK, поэтому запись inbox идёт
после поездки, но в одной транзакции. Advisory lock до lookup сериализует повторы;
хеш-коллизия лишь задержит другую команду, не подменит её UUID. Создание использует
тот же usecase, что HTTP/gRPC. Его лог/метрика отложены через AfterCommit до
внешнего commit; rollback inbox не создаёт ложного успешного события. Это причина
изменения create usecase в ЛР4; замена push-гейтвея бизнес-логику не меняла.
Сбой после commit БД до commit offset даёт повторную доставку, поглощаемую inbox.

DLQ сохраняет исходные key/value/headers и добавляет dlq.reason, dlq.error,
dlq.original_topic, dlq.original_partition, dlq.original_offset, dlq.occurred_at.
Отправка логируется Error. До подтверждения DLQ offset не коммитится; при сбое
не коммитятся и последующие сообщения той же партиции. Бизнес-ретраев нет;
переподключение к брокеру и повтор неподтверждённой доставки — гарантия at-least-once,
не exactly-once. Топики создаёт окружение, не приложение.

Проверка в Redpanda Console (URL из connect): валидная команда, её дубль, битый
JSON, следующая валидная команда. Проверить две поездки, один duplicate и DLQ
с headers; лаг группы должен уйти в ноль. Снимок DLQ приложить к PR.
[Реальная локальная проверка ЛР4](docs/lab04/live.md) описывает RPC, Push,
формат события, W3C и работу при недоступном брокере.

## Архитектура

```text
cmd/trip-service → container (ручная сборка, одна точка)
HTTP + gRPC → одни usecase/trip/{create,get,finish} и position/{save,list} → domain/trip
consumer/tripcommands → usecase/trip/createcommand → общий create + inbox
usecase → узкие интерфейсы потребителя → repository/trip → infra/postgres/transaction
finish → интерфейс publisher → infra/kafka
container → infra/telemetry (SDK, slog, инструментирование HTTP/pgx)
```

Интерфейсы объявлены в contract.go потребителя; рядом сгенерированные mocks_test.go.
Домен не импортирует HTTP/pgx/OTel, protobuf/Kafka не проникают в usecase; depguard
проверяет границы, включая запрет repo/infra в HTTP и gRPC. Единые мапперы ошибок
по одному на транспорт. Container создаёт конкретные зависимости, main только
читает env, запускает и обрабатывает сигналы. Generated OpenAPI остаётся в api/
по conventions, protobuf — internal/generated. Наблюдаемость HTTP лежит рядом
с SDK в infra/telemetry и подключается контейнером, а не транспортом.

Read committed + SELECT FOR UPDATE сериализуют finish/positions. Частичный
уникальный индекс trips_one_active_driver_idx гарантирует одного active водителя;
только 23505 именно этого индекса переводится в driver_busy. Вложенный Do использует
ту же tx; callback-ошибка должна вернуться вызывающему. Rollback при ошибке/панике
ограничен независимым контекстом, паника не подавляется.

## Наблюдаемость

OTel SDK отправляет OTLP в коллектор; прямых клиентов Jaeger/Prometheus нет.
Resource: service.name=trip-service, namespace=tripgo, service.version из env,
deployment.environment=local. W3C TraceContext через gRPC metadata/Kafka headers:
publish-спан создаётся до injection, consume извлекает контекст и продолжает трейс
до SQL. Воркеры координат начинают trace со span link на сканирование.

HTTP-цепочка Recover → Tracing → Logging → Metrics → router. Буфер ответа и общее
состояние обеспечивают один 500, корректный error-span/метрики даже при панике
после частичной записи. Шаблон маршрута определяется до обработки, UUID не попадает
в labels. Span — METHOD /route/{tripId}; каждый SQL — дочерний span с operation,
collection, error.type. Старые milliseconds-гистограммы otelpgx/otelhttp/otelgrpc
не дублируют канонические метрики в секундах. Параметры SQL не собираются.

| Метрика | Тип / атрибуты |
|---|---|
| http.server.request.duration | histogram s; http.request.method, http.route, http.response.status_code |
| http.server.active_requests | up-down counter; method, route |
| db.client.operation.duration | histogram s; db.operation.name, db.collection.name, error.type |
| tripgo.trips.created/completed | counters без labels, после commit |
| tripgo.trips.active | gauge, bounded запрос к БД |
| tripgo.positions.saved | counter |
| tripgo.stale_checks | counter result=queued/duplicate/dropped |
| tripgo.stale_checks.rows_read | histogram строк за тик |
| tripgo.position_requests.queue.size/workers.active | gauges |
| tripgo.position_requests | counter result=success/error/cancelled |
| tripgo.position_requests.duration | histogram s; result фактического вызова |
| rpc.server.duration, rpc.client.duration | histogram s; rpc.method, rpc.grpc.status_code |
| messaging.publish.duration | histogram s; messaging.destination.name |
| tripgo.events.published | counter; event_type, result=ok/error |
| tripgo.commands.consumed | counter; result=ok/duplicate/dlq |
| tripgo.consumer.lag | gauge, high watermark минус committed offsets группы |

Логи JSON slog в stdout, LOG_LEVEL из env, service и trace_id/span_id через
context-aware handler. Один request handled после ответа с method/route/status/
duration_ms: 2xx/4xx Info, 5xx Error. Бизнес-события отдельно после commit.
Тела, секреты и персональные данные не логируются.

[Jaeger ЛР2](docs/lab02/jaeger.png) и [Grafana ЛР2](docs/lab02/grafana.png) — реальные
снимки локального OTLP→Jaeger/Prometheus/Grafana, временный custom dashboard:
12 HTTP-запросов (6×200, 2×201, 4×409), две созданные/завершённые поездки;
finish 1,1 мс с пятью PostgreSQL child spans. Недоступный коллектор также проверен:
все API-запросы работают, при бюджете 4s SIGTERM завершается кодом 0 за 1s.

## Границы

Выполнены обязательные ЛР1–4, приоритетная очередь/порционная выборка ЛР3 и W3C
через gRPC/Kafka. HTTP-идемпотентность по Idempotency-Key, Docker-образ,
WatchTripPositions и mutation testing не реализованы. Inbox не означает надёжную
исходящую доставку: transactional outbox относится к ЛР5.
