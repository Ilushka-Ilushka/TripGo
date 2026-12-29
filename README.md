# TripGo — лабораторная работа 02

HTTP-сервис поездок на Go: создание, получение и завершение поездки, PostgreSQL,
контекстный менеджер транзакций, OpenTelemetry. Контракт и две миграции ЛР1
не изменены. Модуль `github.com/Ilushka-Ilushka/TripGo`.

## Запуск

Нужны Go 1.24.4+, `make` и установленный `tripgoctl` с рабочим Docker/Kubernetes
окружением курса. Go-инструменты закреплены в `go.mod`, глобальная установка
`goose` и `oapi-codegen` не нужна. Для линтера нужен `golangci-lint` v2,
собранный Go 1.24+; проверено на v2.4.0.

```sh
tripgoctl cluster start
tripgoctl environment start
tripgoctl connect
make migrate
make run
```

`environment.toml` включает PostgreSQL и observability. Make задаёт локальные defaults,
не заменяя экспортированные значения, затем читает созданный `tripgoctl` файл
`.env`. Явные аргументы `make NAME=value` имеют наивысший приоритет.
Не заменяйте адрес из `.env` примером. При запуске без Make экспортируйте все
переменные самостоятельно; приложение не читает dotenv и не подставляет defaults.
При недоступной базе или неверной конфигурации процесс завершается с ошибкой.
Миграции запускаются отдельно, сервис схему не меняет.

```sh
make build
make test                 # unit: -race -count=2, покрытие каждого пакета и итог
make vet
make lint                 # обязательный набор golangci-lint v2 и проверки слоёв
make generate             # OpenAPI + соседние mocks_test.go через go:generate
make migrate-down         # откат одной миграции; повторить для отката обеих
```

Для интеграционных тестов нужна отдельная тестовая БД с применёнными миграциями:

```sh
make migrate DATABASE_URL="$TEST_DATABASE_URL"
TEST_DATABASE_URL="$TEST_DATABASE_URL" make test-integration
```

Тесты создают случайные UUID и удаляют только свои поездки. Проверяют 20
конкурентных созданий, два конкурентных завершения, журнал, rollback при ошибке
второй вставки и панике, вложенную транзакцию, неизменность времени после чтения
из БД. Интеграционные тесты отделены тегом `integration`. Unit-тесты используют
сгенерированный `gomock`: успехи и ошибки usecase, валидация, переход состояния,
единый маппер и хендлеры через `httptest`. Внешний коллектор для `make test` не
нужен: сигналы проверяются in-memory reader/exporter. Проверено покрытие домена
и каждого usecase 100% (минимум задания — 50%). Кеши Go и отчёт покрытия находятся
в игнорируемом `.cache/`.

## Конфигурация

Обязательные переменные перечислены ниже; `OTEL_TRACES_SAMPLER_ARG` требуется
для ratio-сэмплеров, `SERVICE_VERSION` по умолчанию `dev`. Значения для локального
запуска есть в `.env.example`.

| Переменная | Назначение | Пример |
|---|---|---|
| `HTTP_ADDR` | адрес HTTP listener | `:8080` |
| `LOG_LEVEL` | уровень slog | `info` |
| `SHUTDOWN_TIMEOUT` | бюджет остановки | `10s` |
| `HTTP_READ_TIMEOUT` | чтение запроса | `10s` |
| `HTTP_READ_HEADER_TIMEOUT` | чтение заголовков | `3s` |
| `HTTP_WRITE_TIMEOUT` | запись ответа | `15s` |
| `HTTP_IDLE_TIMEOUT` | keep-alive | `60s` |
| `DATABASE_URL` | DSN PostgreSQL из tripgoctl | см. `.env` |
| `DATABASE_MAX_CONNS` | максимум соединений, больше нуля | `10` |
| `DATABASE_MIN_CONNS` | минимум, не больше максимума | `2` |
| `DATABASE_MAX_CONN_LIFETIME` | время жизни соединения | `30m` |
| `DATABASE_CONNECT_TIMEOUT` | подключение и стартовый ping | `5s` |
| `DATABASE_QUERY_TIMEOUT` | запрос и общий бюджет транзакции | `3s` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | коллектор из tripgoctl connect | `http://localhost:4317` |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | транспорт OTLP | `grpc` или `http/protobuf` |
| `OTEL_TRACES_SAMPLER` | always_on/off, traceidratio, parentbased-варианты | `parentbased_always_on` |
| `OTEL_TRACES_SAMPLER_ARG` | доля для ratio, 0..1 | `1` |
| `SERVICE_VERSION` | версия в OTel resource | `dev` |

Таймауты должны быть положительными. У `SIGINT` и `SIGTERM` один путь остановки:
закрыть listener, дождаться запросов, остановить экспорт телеметрии, закрыть пул.
Сбор метрик останавливается до пула, так как gauge читает БД. Экспорт получает
не больше секунды и четверти оставшегося бюджета. Недоступный коллектор означает
предупреждение и потерю буфера, но не ошибку завершения и не блокировку пула.
Это проверено и тестом, и живым запуском: при выключенном коллекторе, работающей
БД и бюджете 4 секунды все API-запросы прошли, SIGTERM завершился с кодом 0 за
1 секунду. При исчерпании общего бюджета HTTP-соединения закрываются
принудительно, процесс возвращает ошибку.

## HTTP

- `POST /api/v1/trips` → `201`, `Location` и поездка;
- `GET /api/v1/trips/{tripId}` → `200` или `404`;
- `POST /api/v1/trips/{tripId}/finish` → `200`, повтор → `409 trip_completed`;
- `GET /health` → `200`, без доступа к БД;
- `GET /ready` → `200` или `503`, с ограниченным по времени ping.

Тело создания — по неизменённому контракту в `contracts/openapi/`.
Проверяются обязательные поля, UUID (включая запрет нулевых user/driver UUID),
диапазоны координат, неотрицательная целочисленная цена, отсутствие неизвестных
полей и лимит тела 1 MiB. Ошибки API — `application/problem+json`, внутренние
ошибки доступны только в логах. Health/readiness всегда используют JSON.

## Решения

- **Read committed**: PostgreSQL блокирует строку при `SELECT FOR UPDATE` для
  завершения, поэтому второй конкурентный finish видит уже завершённую поездку.
  Serializable здесь не нужен: инвариант водителя закреплён уникальным индексом.
- Частичный уникальный индекс `trips_one_active_driver_idx` разрешает только
  одну `active` поездку водителя. Распознаётся SQLSTATE `23505` именно этого
  индекса, другие ошибки целостности не маскируются как `driver_busy`.
- `Do` хранит транзакцию в приватном context key, привязанном к экземпляру пула.
  Репозитории выбирают транзакцию из контекста либо пул. Вложенный `Do` использует
  ту же транзакцию (без savepoint). Ошибка должна возвращаться вызывающему коду.
  Commit выполняется только после успешного callback; defer делает rollback при
  ошибке и панике с отдельным ограниченным контекстом, не подавляя панику.
- Создание и завершение записывают поездку и историю в одной транзакции.
  В бизнес-коде нет импортов pgx и знаний о пуле.
- Время создания и завершения нормализуется в UTC с точностью до микросекунды
  до записи. Чтение также возвращает UTC: JSON сразу после команды совпадает с
  последующим GET, несмотря на округление PostgreSQL и локальную временную зону.
- Генерация находится в `api/`, как требует раздел структуры conventions.
  YAML курса не редактируется; фильтр операций лежит в конфигурации генератора.
  OpenAPI используется также для валидации входящих запросов.
- `last_position_at` присутствует в HTTP-контракте, но колонка появляется только
  в ЛР3 по schema.md. В ЛР1 значение отсутствует/null; миграция ЛР3 не опережается.

## Архитектура

```text
cmd/trip-service → container (ручная сборка, одна точка)
HTTP/trip/{create,get,finish} → usecase/trip/{create,get,finish} → domain/trip
                                           ↓ интерфейсы потребителя
                                  repository/trip → infra/postgres/transaction
container → infra/telemetry (OTel, slog, инструментирование пула и HTTP)
```

- У каждого действия свой пакет хендлера и usecase, свой `contract.go` с узкими
  неэкспортируемыми интерфейсами. Моки генерируются рядом в `mocks_test.go`,
  отдельного общего пакета mocks нет. Logger и бизнес-счётчики передаются явно.
- `domain/trip` содержит модель, валидацию, ошибки и `Finish`: ни pgx, ни HTTP,
  ни OTel. `model` даёт этим же типам межслойные имена без второй модели состояния.
- `http/domainerror` — единственное место перевода доменных ошибок в Problem.
  SQL и внутренний текст не попадают в ответ. Инфраструктурные ошибки оборачиваются
  с контекстом; usecase не знает конкретный репозиторий и транспорт.
- `container` создаёт конкретные зависимости, регистрирует активный gauge,
  передаёт `otelpgx`-tracer пулу и оборачивает роутер middleware. `main` только
  читает env, запускает приложение и обрабатывает сигналы.
- Отступления от иллюстративного дерева задания: кодогенерация остаётся в `api/`
  согласно общим conventions; обёртки HTTP наблюдаемости находятся рядом с SDK в
  `infra/telemetry` и подключаются контейнером, а не импортируются транспортом;
  небольшому репозиторию достаточно одного файла, без пустых save/convert файлов.
- `.golangci.yml` сохраняет весь обязательный набор линтеров, gofumpt/gci,
  запрещает инфраструктуру в домене/usecase и repo/infra в HTTP через depguard.

## Наблюдаемость

Все сигналы идут по OTLP в коллектор; прямых клиентов Prometheus/Jaeger нет.
Resource: `service.name=trip-service`, `service.namespace=tripgo`, версия сборки,
`deployment.environment=local`. Контекст распространяется через W3C TraceContext.

Цепочка фиксирована: **Recover → Tracing → Logging → Metrics → router**.
Паника откладывается до внешнего Recover; финализация ответа, логов и метрик
использует общее состояние запроса. Поэтому даже после частичной записи ответа
паника даёт один корректный 500, завершённый error-span и decrement active_requests.
Шаблон маршрута определяется до обработки, значения tripId не становятся метками.
Имя HTTP-спана — `METHOD /route/{tripId}`. Запросы БД получают дочерние спаны
на уровне пула, с `db.operation.name`, `db.collection.name`, `error.type`.

| Метрика | Тип, единица | Атрибуты |
|---|---|---|
| `http.server.request.duration` | histogram, s | `http.request.method`, `http.route`, `http.response.status_code` |
| `http.server.active_requests` | up-down counter | `http.request.method`, `http.route` |
| `db.client.operation.duration` | histogram, s | `db.operation.name`, `db.collection.name`, `error.type` |
| `tripgo.trips.created` | counter | — |
| `tripgo.trips.completed` | counter | — |
| `tripgo.trips.active` | observable gauge | — |

Счётчики команд увеличиваются только после commit. Gauge считает сохранённые
active-поездки ограниченным запросом, поэтому переживает рестарт и учитывает другие
инстансы. Обёртка otelpgx исправляет несовпадение старой библиотеки с каталогом:
каноническая DB histogram пишет секунды и нужные атрибуты, исходная histogram в
миллисекундах отключена. Параметры SQL не собираются. HTTP-инструментирование
также не дублирует duration из otelhttp.

Логи — JSON `slog` в stdout; service, trace_id/span_id добавляет context-aware
handler. Middleware пишет одну строку `request handled` после ответа с method,
route, status, duration_ms; 2xx/4xx — Info, 5xx — Error. Создание/завершение поездки
логируются отдельно после commit. Тела и персональные данные не логируются.

Проверка с окружением курса:

1. `tripgoctl environment start && tripgoctl connect`, затем `make run`.
2. Создать и завершить поездку по контракту. Взять trace_id из лога.
3. В Jaeger по URL из connect найти этот trace_id и вложенные SQL-спаны.
4. В Grafana проверить `http_server_request_duration` и `tripgo_trips_created`.
5. Снять скриншоты Jaeger/Grafana для PR. In-memory тесты не заменяют эти снимки.
6. Выключить коллектор: ручки продолжают отвечать, остановка остаётся ограниченной.

### Проверенные скриншоты

Проверен настоящий локальный путь **OTLP → Jaeger / Prometheus / Grafana**.
Для демонстрации в Grafana использован временный пользовательский dashboard.
Два запуска сценария дали 12 HTTP-запросов: 6 ответов `200`, 2 ответа `201` и
4 ответа `409`; созданы и завершены две поездки. В примере трейса завершение
заняло 1,1 мс и содержит пять дочерних PostgreSQL-спанов.

- [Jaeger: трейс завершения поездки с PostgreSQL-спанами](docs/lab02/jaeger.png).
- [Grafana: HTTP-ответы и бизнес-счётчики двух запусков](docs/lab02/grafana.png).

## Границы работы

Реализованы обязательные ЛР1–2. Идемпотентность, Docker-образ и mutation testing —
необязательные бонусы, не реализованы; `Idempotency-Key` не используется.
Координаты/фоновые воркеры и брокер относятся к следующим работам; новых ручек
и миграций в ЛР2 нет.
