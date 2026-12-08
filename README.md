# OrderFlow

Микросервисная система предзаказа выпечки на Go: покупатель выбирает продукцию и интервал самовывоза, пекарня резервирует оба ресурса и регистрирует фактическую выдачу.

## Архитектура

Три независимо запускаемых приложения в одном Go-модуле. У каждого собственная база PostgreSQL; прямых запросов в чужую базу нет.

```mermaid
flowchart LR
    UI[Swagger UI] -->|REST 8081| P[Product Service]
    UI -->|REST 8082| O[Order Service]
    UI -->|REST 8084| S[Pickup Service]
    O -->|gRPC 50051| P
    O -->|gRPC 50052| S
    P --> PD[(products_db)]
    O --> OD[(orders_db)]
    S --> SD[(pickup_db)]
    P --> R[(Redis)]
    O -->|order.events| K[Kafka]
    K -->|order.events| P
    K -->|order.events| S
    P -->|product.events| K
    S -->|pickup.events| K
    K -->|product.events, pickup.events| O
```

- Product Service: каталог, цены, проверка и резервирование остатков, возврат продукции при отмене.
- Order Service: оформление, расчёт стоимости, координация Saga, отмена и статусы заказов.
- Pickup Service: интервалы, вместимость, бронирования, освобождение мест и фактическая выдача.
- PostgreSQL: SQL через database/sql и pgx, отдельный transactional outbox в каждой базе.
- Redis: Cache-Aside карточек товаров с TTL 5 минут; резервирование всегда использует PostgreSQL.
- Kafka: асинхронный обмен с ручным подтверждением offset и повтором временных ошибок.
- REST: net/http; Swagger UI читает спецификации из docs. Kafka UI позволяет просматривать сообщения.

## Запуск

Нужны Docker Desktop или Docker Engine с Compose v2 и доступ к образам и Go-зависимостям. Go и protoc на хосте для Docker-сборки не нужны.

```bash
docker compose up --build -d
docker compose ps
docker compose logs -f product-service order-service pickup-service
```

`kafka-init` должен завершиться с кодом 0: это одноразовое создание трёх топиков. При пустом PostgreSQL выполняются `deploy/01-init.sql` и `deploy/03-pickup.sql`. Данные сохраняются в Docker volumes.

Для существующей установки останови бизнес-сервисы, примени миграции и обнови контейнеры. Команды для PowerShell:

```powershell
docker compose stop product-service order-service pickup-service
Get-Content -Raw deploy/02-completed-status.sql | docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U orderflow -d orders_db
Get-Content -Raw deploy/03-pickup.sql | docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U orderflow -d postgres
docker compose up --build -d
```

Миграция `03-pickup.sql` допускает повторный запуск и сохраняет старые заказы без интервала. Их можно просматривать и отменять. Перед обновлением заверши выдачу старых подтверждённых заказов: новый API выдачи требует бронирования Pickup. Новые заказы требуют `pickup_slot_id`.

| Адрес | Назначение |
|---|---|
| http://localhost:8080 | Swagger UI, три спецификации |
| http://localhost:8081/health | Product Service |
| http://localhost:8082/health | Order Service |
| http://localhost:8083 | Kafka UI |
| http://localhost:8084/health | Pickup Service |
| localhost:50051 | Product gRPC |
| localhost:50052 | Pickup gRPC |
| localhost:5432 | PostgreSQL, пользователь и пароль orderflow |
| localhost:6379 | Redis |
| localhost:9092 | Kafka с хоста |

Остановка без потери данных: `docker compose down`. Команда `docker compose down -v` удаляет локальные базы и сообщения Kafka.

## Демонстрация через Swagger

1. В Product Service создай круассан (10 штук, `price_cents: 12000`) и багет (8 штук, `price_cents: 9000`). Сохрани UUID товаров. Цены указаны в копейках.
2. В Pickup Service создай будущий интервал POST /api/pickup/slots: `start_at`, `end_at`, `capacity: 5`. Например, `2027-01-15T10:00:00+03:00` — `2027-01-15T10:30:00+03:00`; замени дату на будущую. Время передаётся в RFC3339 с часовым поясом.
3. В Order Service оформи заказ, подставив UUID:

```json
{"customer_name":"Алексей","pickup_slot_id":"UUID интервала","items":[{"product_id":"UUID круассана","quantity":3},{"product_id":"UUID багета","quantity":2}]}
```

HTTP 202 возвращает `PENDING` и `total_cents: 54000`. После обоих резервов GET /api/orders/{id} покажет `CONFIRMED`; останутся 7 круассанов, 6 багетов и 4 места в интервале.

Для отмены вызови POST /api/orders/{id}/cancel. Место освободится сразу, продукция вернётся по событию. Повторная отмена безопасна.

Для выдачи вызови POST /api/pickup/orders/{id}/complete в Pickup Service (8084). Ответ содержит бронирование с `COMPLETED` и `completed_at`; Order асинхронно перейдёт в `COMPLETED`. Если `order.confirmed` ещё не доставлен в Pickup, выдача возвращает 409 — повтори запрос после доставки события. Повторная выдача возвращает ту же запись, отмена выданного заказа запрещена.

Один заказ занимает одно место независимо от количества изделий. `RESERVED` и `COMPLETED` учитываются в вместимости; `RELEASED` и `REJECTED` не занимают место. Интервалы не пересекаются, соседние интервалы разрешены. Список доступных интервалов включает только будущие со свободными местами; запрос по ID показывает и заполненные, и прошедшие. Выдачу можно зарегистрировать вне временных границ интервала.

## Saga и межсервисное взаимодействие

1. Order проверяет позиции через Product `CheckAvailability`, получая актуальные цены и остатки, и интервал через Pickup `CheckSlotAvailability`. Эти вызовы не создают резервов. Product `GetProduct` также доступен для чтения карточки.
2. Заказ `PENDING`, позиции и `order.created` атомарно записываются в orders_db. REST возвращает 202, outbox публикует событие позже.
3. Product и Pickup независимо получают событие в собственных consumer groups, резервируют ресурсы и сохраняют результат в своих outbox.
4. Order сохраняет подтверждение каждого участника. Только оба успешных резерва переводят заказ в `CONFIRMED`; событие `order.confirmed` разрешает выдачу в Pickup.
5. Любой отказ переводит `PENDING` в `REJECTED` и атомарно сохраняет `order.cancelled` для компенсации обоих резервов. Поздний успешный результат не изменит итоговый статус.
6. Для отмены подтверждённого заказа Order вызывает Pickup `CancelReservation`. Отмена и выдача блокируют одну строку бронирования; проигравшая операция получает конфликт. Pickup сохраняет `pickup.cancelled` вместе с освобождением места: событие завершит отмену в Order даже при потере gRPC-ответа или временном сбое Order DB. Order публикует `order.cancelled` для возврата продукции.
7. При выдаче Pickup атомарно сохраняет статус, время и `pickup.completed`. Order завершает заказ по событию.

| Топик | Событие | Producer | Consumer |
|---|---|---|---|
| order.events | order.created | Order | Product, Pickup |
| order.events | order.cancelled | Order | Product, Pickup |
| order.events | order.confirmed | Order | Pickup |
| product.events | product.reserved | Product | Order |
| product.events | product.reservation_failed | Product | Order |
| pickup.events | pickup.reserved | Pickup | Order |
| pickup.events | pickup.reservation_failed | Pickup | Order |
| pickup.events | pickup.completed | Pickup | Order |
| pickup.events | pickup.cancelled | Pickup | Order |

`order.confirmed`, `pickup.cancelled` и gRPC `CancelReservation` — служебное согласование отмены и выдачи. Product игнорирует `order.confirmed`.

Если ресурс уже недоступен при gRPC-проверке, REST возвращает 409 без создания заказа. Если он закончился до обработки Kafka, заказ отклоняется через Saga и успешный резерв компенсируется. Компенсация выполняется асинхронно.

В Kafka UI открой Topics → нужный топик → Messages → Earliest. Key — UUID заказа, Value — JSON с `event_id`, `event_type`, `order_id` и данными события. Consumer Groups показывают offsets и lag каждой группы.

## REST API

| Сервис | Метод | URL | Назначение |
|---|---|---|---|
| Product | GET, POST | /api/products | Каталог, создание товара |
| Product | GET, PUT, DELETE | /api/products/{id} | Карточка, изменение, архивирование |
| Product | PATCH | /api/products/{id}/stock | Установка свободного остатка |
| Order | GET, POST | /api/orders | Список, оформление |
| Order | GET | /api/orders/{id} | Заказ и статус |
| Order | POST | /api/orders/{id}/cancel | Отмена |
| Pickup | POST | /api/pickup/slots | Создание интервала |
| Pickup | GET | /api/pickup/slots | Будущие интервалы со свободными местами |
| Pickup | GET | /api/pickup/slots/{id} | Вместимость, занято и свободно |
| Pickup | PATCH | /api/pickup/slots/{id}/capacity | Вместимость, не ниже занятого количества |
| Pickup | POST | /api/pickup/orders/{id}/complete | Фактическая выдача |

Прежний POST /api/orders/{id}/complete заменён операцией Pickup. Архивирование сохраняет товары для освобождения существующих резервов. PUT товара не меняет остаток; PATCH stock меняет только свободное количество.

## Структура кода

```text
cmd/product-service/       — запуск каталога, HTTP, gRPC, Kafka
cmd/order-service/         — запуск заказов, gRPC-клиенты, Kafka
cmd/pickup-service/        — запуск самовывоза, HTTP, gRPC, Kafka
internal/domain/          — модели, события, константы, валидация
internal/product/         — бизнес-логика продукции
internal/order/           — оформление и переходы Saga
internal/pickup/          — бизнес-логика самовывоза
internal/postgres/        — SQL-репозитории, транзакции, outbox
internal/cache/           — Redis
internal/broker/          — producer, consumer, публикация outbox
internal/transport/       — HTTP и gRPC адаптеры
internal/config/          — таймауты и переменные окружения
proto/product/, proto/pickup/ — protobuf-контракты
deploy/                   — SQL-миграции и smoke test
docs/                     — OpenAPI спецификации
.github/workflows/        — CI
```

## Надёжность и ограничения

- Transactional outbox атомарно сохраняет бизнес-изменение и событие. Сообщение отмечается отправленным только после подтверждения Kafka.
- Доставка at-least-once: уникальный `order_id` и переходы статусов предотвращают повторное резервирование, освобождение и выдачу.
- Вместимость защищена блокировкой строки интервала. Подсчёт занятых мест выполняется отдельным запросом после получения блокировки, со свежим snapshot PostgreSQL.
- Время хранится в `timestamptz`. `slot_id` допускает NULL только для неуспешных резервов и записей отмены, поступившей до создания бронирования; активное бронирование всегда ссылается на интервал.
- Kafka Hash по `order_id` сохраняет порядок внутри топика. Между топиками порядок не гарантирован; Order сериализует результаты блокировкой своей строки заказа.
- Учебная конфигурация: одна партиция и один экземпляр каждого сервиса, один publisher outbox на сервис. Масштабирование publisher требует отдельного механизма захвата записей.
- Отмена требует доступности Pickup. При потере ответа `pickup.cancelled` доводит её до конца; продукция возвращается асинхронно. Повтор запроса безопасен.
- Redis может временно отдавать устаревшие карточки; критические проверки используют PostgreSQL.
- Нет TLS, авторизации, пагинации, DLQ, HTTP Idempotency-Key и автоматического запуска миграций на существующем томе. Порты Compose доступны только локально.

## Проверки и разработка

В Docker protobuf генерируется автоматически. Для локальной разработки нужны Go 1.23+, protoc и плагины:

```bash
go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.5
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1
# Добавить $(go env GOPATH)/bin в PATH
make proto
go mod tidy
go vet ./...
go test ./...
go test -race ./...
make coverage
```

`go.sum` фиксирует контрольные суммы зависимостей. Сгенерированные protobuf-файлы не хранятся в Git и исключены из покрытия рукописного кода.

Для тестов на реальном PostgreSQL задай URL отдельной тестовой базы. Каждый тест создаёт и удаляет собственную схему:

```powershell
$env:TEST_POSTGRES_URL = 'postgres://orderflow:orderflow@localhost:55439/postgres?sslmode=disable'
go test ./internal/postgres
```

Без переменной SQL-интеграционные тесты пропускаются. Они проверяют конкурентное бронирование, оба направления компенсации Saga, повторные события, откат при ошибке outbox и гонку отмены с выдачей. Unit-тесты покрывают бизнес-логику, REST, gRPC через bufconn, sqlmock, Redis через miniredis и публикацию outbox.

После запуска Compose:

```bash
python deploy/smoke.py
```

Smoke test создаёт интервал на один заказ, оформляет и отменяет первый заказ с возвратом продукции и места, затем оформляет второй и регистрирует выдачу в Pickup. Проверяются сумма, остатки, отсутствие мест, повторные операции, запрет отмены после выдачи и асинхронный `COMPLETED`.

GitHub Actions запускает vet, race-тесты, PostgreSQL-интеграционные тесты, проверку покрытия не ниже 50%, сборку трёх Docker-образов и smoke test.
