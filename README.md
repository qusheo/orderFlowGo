# OrderFlow

микросервисная система предзаказа готовой выпечки на Go. Покупатель выбирает изделия для самовывоза, а пекарня резервирует их из доступного остатка.

## 1. Архитектура

Два независимо собираемых и запускаемых приложения, один Go-модуль для удобной разработки и общих контрактов. У каждого сервиса собственная база в одном PostgreSQL, прямых запросов к чужой базе нет

```mermaid
flowchart LR
    UI[Swagger UI] -->|REST 8081| P[Product Service]
    UI -->|REST 8082| O[Order Service]
    O -->|gRPC 50051| P
    P --> PD[(products_db)]
    O --> OD[(orders_db)]
    P --> R[(Redis)]
    O -->|order.events| K[Apache Kafka]
    K -->|order.events| P
    P -->|product.events| K
    K -->|product.events| O
    KU[Kafka UI] --> K
```

- Product Service — каталог, проверка доступности, резервирование и освобождение товаров
- Order Service — оформление, расчёт стоимости, отмена и изменение статуса заказов
- PostgreSQL — основное хранилище, SQL через database/sql и драйвер pgx
- Redis — Cache-Aside для карточек товаров, TTL 5 минут
- gRPC — синхронная проверка доступности и получение актуальной цены
- Kafka — асинхронный обмен событиями и eventual consistency
- REST API — стандартный net/http, без лишних зависимостей Gin и ORM
- Swagger UI — интерактивная документация OpenAPI 3.0.3
- Kafka UI — топики, сообщения и группы потребителей

## 2. Запуск

Понадобятся Docker Desktop или Docker Engine с Docker Compose v2 и доступ в интернет для скачивания образов и Go-зависимостей. Для запуска Go и protoc на хосте не нужны

```bash
docker compose up --build -d
docker compose ps
docker compose logs -f product-service order-service
```

Контейнер kafka-init должен завершиться с кодом 0: это одноразовое создание топиков, а не постоянно работающий сервис. PostgreSQL выполняет deploy/01-init.sql при первом запуске с пустым томом. Данные и журнал Kafka сохраняются в Docker volumes

Если база создана до добавления выдачи заказов, один раз обнови список статусов в запущенном PostgreSQL. Команда для PowerShell:

```powershell
Get-Content -Raw deploy/02-completed-status.sql | docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U orderflow -d orders_db
```

| Адрес | Назначение |
|---|---|
| http://localhost:8080 | Swagger UI |
| http://localhost:8081/health | Product Service |
| http://localhost:8082/health | Order Service |
| http://localhost:8083 | Kafka UI |
| localhost:50051 | gRPC Product Service |
| localhost:5432 | PostgreSQL, пользователь и пароль orderflow |
| localhost:6379 | Redis |
| localhost:9092 | Kafka с хоста |

Остановка без потери данных: `docker compose down`

Полный сброс локальных данных (удаляет базы и сообщения): `docker compose down -v`

## 3. Демонстрация через Swagger

Открой http://localhost:8080 и выбери Product Service → POST /api/products → Try it out. Выполни запрос дважды, сначала с примером «Круассан» (10 штук по 120 ₽), затем с примером «Багет» (8 штук по 90 ₽). Сохрани UUID из каждого ответа. В API цены указаны в копейках.

В Order Service → POST /api/orders подставь оба UUID и оформи предзаказ для самовывоза.

```json
{"customer_name":"Алексей","items":[{"product_id":"UUID круассана","quantity":3},{"product_id":"UUID багета","quantity":2}]}
```

Ответ HTTP 202 содержит статус `PENDING` и `total_cents` 54000 (540 ₽). Проверь статус через GET /api/orders/{id}. После обработки события он станет `CONFIRMED`. Поле `quantity` в GET /api/products показывает доступное количество.

| Выпечка | До заказа | В резерве по заказу | Доступно после подтверждения |
|---|---:|---:|---:|
| Круассан | 10 | 3 | 7 |
| Багет | 8 | 2 | 6 |

Когда покупатель заберёт выпечку, выполни POST /api/orders/{id}/complete. Заказ получит статус `COMPLETED`. В продаже останутся 7 круассанов и 6 багетов.

Если покупатель передумал до выдачи, выполни POST /api/orders/{id}/cancel для подтверждённого заказа. Статус станет `CANCELLED`. После обработки отмены в каталоге снова будут доступны 10 круассанов и 8 багетов.

Для наглядной демонстрации задержки: `docker compose stop kafka` при работающих сервисах, затем создать заказ на доступный товар. gRPC продолжит работать, заказ сохранится PENDING, сообщение будет в outbox. После `docker compose start kafka` дождись CONFIRMED

Swagger — отдельный контейнер, который читает две статические OpenAPI-спецификации из docs. Он отправляет REST-запросы напрямую в сервисы, а не взаимодействует с Kafka и не заменяет gRPC. При изменении API обновляй соответствующий YAML

## 4. Kafka UI

Открой http://localhost:8083 → cluster orderflow → Topics → order.events или product.events → Messages. Выбери чтение с начала (Earliest) и просмотри Key, Value, Partition, Offset. Key — UUID заказа, Value — JSON с event_id, event_type, order_id и дополнительными полями

| Топик | Тип события | Producer | Consumer |
|---|---|---|---|
| order.events | order.created | Order Service | Product Service |
| order.events | order.cancelled | Order Service | Product Service |
| product.events | product.reserved | Product Service | Order Service |
| product.events | product.reservation_failed | Product Service | Order Service |

Два топика вместо четырёх обеспечивают порядок событий одного направления по ключу заказа. Для учебного проекта используется одна партиция в каждом топике и одна реплика каждого сервиса. В Consumer Groups можно увидеть группы product-service и order-service, их offsets и lag. Если lag равен 0, группа обработала все доступные сообщения

Kafka UI не является бизнес-сервисом: он подключается к брокеру для просмотра состояния и сообщений. Для штатной демонстрации не нужно вручную публиковать события

## 5. Жизненный цикл заказа

1. POST /api/orders проверяет входные данные
2. Order Service вызывает Product Service по gRPC CheckAvailability, получает текущие цену и доступное количество из PostgreSQL
3. Заказ, позиции и order.created записываются в одной транзакции в orders_db, клиент получает HTTP 202 PENDING, не ожидая резервирования
4. Фоновый producer публикует событие из outbox в Kafka
5. Product Service получает событие, блокирует строки товаров в стабильном порядке, проверяет все остатки и резервирует все позиции в одной транзакции
6. Product Service записывает результат в свой outbox, очищает кэш изменённых товаров и публикует product.reserved либо product.reservation_failed
7. Order Service принимает результат и меняет PENDING на CONFIRMED либо REJECTED
8. Отмена допустима после CONFIRMED, повторная отмена возвращает CANCELLED без нового события, product-service освобождает резерв после order.cancelled
9. При самовывозе Order Service переводит CONFIRMED в COMPLETED. Повторная выдача возвращает тот же заказ. Отмена выданного заказа и выдача отменённого возвращают HTTP 409.

Если товара уже не хватает при gRPC-проверке, REST возвращает 409 без создания заказа. Если остаток изменился между проверкой и обработкой Kafka, заказ переходит в REJECTED — это разные сценарии

## 6. REST API

| Метод | URL | Назначение |
|---|---|---|
| GET | /api/products | Активные товары |
| GET | /api/products/{id} | Карточка товара |
| POST | /api/products | Создание |
| PUT | /api/products/{id} | Изменение цены, названия, описания |
| PATCH | /api/products/{id}/stock | Установка доступного остатка |
| DELETE | /api/products/{id} | Архивирование товара |
| GET | /api/orders | Заказы с позициями |
| GET | /api/orders/{id} | Заказ и статус |
| POST | /api/orders | Оформление заказа |
| POST | /api/orders/{id}/cancel | Отмена |
| POST | /api/orders/{id}/complete | Выдача при самовывозе |

Архивирование скрывает товар из каталога, но сохраняет его для освобождения уже существующих резервов. PATCH stock изменяет свободный остаток, а не сумму свободных и зарезервированных товаров. PUT не изменяет остаток

## 7. Структура кода

```text
cmd/product-service/main.go  — сборка зависимостей, HTTP и gRPC серверы, Kafka
cmd/order-service/main.go    — сборка зависимостей, HTTP, gRPC клиент, Kafka
internal/domain/             — модели, константы, общая валидация
internal/product/            — бизнес-логика товаров, интерфейсы зависимостей
internal/order/              — бизнес-логика заказов, расчёт суммы
internal/postgres/           — SQL-репозитории, транзакции, outbox
internal/cache/              — Redis
internal/broker/             — producer, consumer, публикация outbox
internal/transport/          — HTTP-обработчики, gRPC адаптеры
internal/config/             — таймауты и переменные окружения
proto/product/               — protobuf контракт
deploy/                     — SQL и smoke test
docs/                       — OpenAPI спецификации
.github/workflows/          — GitHub Actions
```

## 8. Надёжность и ограничения

- Transactional Outbox — изменение БД и запись события атомарны, Kafka-публикация выполняется позже, сообщение отмечается опубликованным только после подтверждения брокера
- At-least-once — возможны дубли, таблица reservations с уникальным order_id и проверка статуса заказа предотвращают повторное списание, освобождение и перезапись финального статуса
- Consumer подтверждает offset после успешной обработки, при временной ошибке повторяет сообщение, некорректные сообщения логируются и пропускаются
- Kafka Hash по order_id сохраняет порядок в рамках одного топика, один worker outbox на сервис; горизонтальное масштабирование outbox потребовало бы отдельного механизма захвата записей
- Критичные операции используют PostgreSQL, кэш не является источником истины; Redis может временно отдавать устаревшую карточку при сбое инвалидации или конкурентных запросах, TTL ограничивает срок хранения
- Локальная учебная конфигурация без TLS, авторизации, пагинации, DLQ и продвинутых миграций, без внешнего доступа по умолчанию
- Отмена немедленно меняет статус заказа, складской остаток восстанавливается позже; промежуточный статус отмены не вводится
- Публикация повторного события и повторный HTTP POST создания заказа — разные операции, отдельный HTTP Idempotency-Key не реализован

## 9. Тестирование и локальная разработка

В Docker сборке автоматически создаются Go-файлы из proto. При локальной разработке установи Go 1.23+, protoc и два плагина (в Windows можно использовать Git Bash или выполнять команды вручную):

```bash
go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.5
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1
# Добавить $(go env GOPATH)/bin в PATH
protoc --go_out=. --go_opt=paths=source_relative --go-grpc_out=. --go-grpc_opt=paths=source_relative proto/product/product.proto
go mod tidy
go test ./...
go test -race ./...
go test -coverprofile=coverage.out ./cmd/... ./internal/...
go tool cover -func=coverage.out
go tool cover -html=coverage.out -o coverage.html
```

Сгенерированные protobuf-файлы исключены из метрики покрытия рукописного кода, но компилируются и тестируются через gRPC. GitHub Actions проверяет порог 50% для бизнес-логики и всех рукописных пакетов отдельно, а также собирает Docker-образы и запускает интеграционный smoke test. go.sum создаётся при первом go mod tidy, после чего его следует добавить в Git

Проверка бизнес-логики без Docker и сторонних модулей:

```bash
go test -coverprofile=core.out ./internal/domain ./internal/product ./internal/order
go tool cover -func=core.out
```

Автотесты включают валидацию, расчёт суммы, статусы заказа, кэш, REST, gRPC через bufconn, SQL-транзакции через sqlmock, Redis через miniredis, публикацию outbox и декодирование событий. Тесты SQL-моков не заменяют реальную проверку БД

После запуска Compose можно выполнить интеграционный сценарий (Python 3, без сторонних библиотек):

```bash
python deploy/smoke.py
```

Smoke test оформляет два предзаказа на круассаны и багеты. Первый отменяется с возвратом остатков, второй выдаётся покупателю. Тест проверяет сумму, доступное количество обеих позиций, повторную выдачу и отказ при попытке отменить выданный заказ.

Фактическая проверка при подготовке архива: три пакета бизнес-логики — 98,5% покрытия операторов после проверки валидации UUID; полный набор, реальная сборка Docker и smoke test требуют окружения с доступом к зависимостям и Docker

## 10. GitHub

Создай пустой репозиторий OrderFlow на GitHub, распакуй проект, выполни в каталоге проекта:

```bash
git init
git add .
git commit -m "Initial OrderFlow implementation"
git branch -M main
git remote add origin https://github.com/YOUR_USERNAME/OrderFlow.git
git push -u origin main
```

После первого локального go mod tidy добавь go.sum и изменения go.mod в репозиторий. Workflow CI запустится при push и pull request. Репозиторий не создаётся автоматически из архива
