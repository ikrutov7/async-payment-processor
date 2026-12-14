# Сервис процессинга платежей

Асинхронный сервис приёма и проведения платежей. HTTP API принимает команду на создание платежа и отдаёт его текущее состояние. Relay, консьюмеры и отправка webhook подключаются следующими этапами.

## Что уже работает

- `GET /health/live` — процесс запущен.
- `GET /health/ready` — процесс отвечает и база выполняет `SELECT 1`. Если базы нет, ответ `503`, без строки подключения в теле.
- Настройки читаются из окружения через Pydantic Settings.
- Сессия SQLAlchemy создаётся на операцию, общего сеанса нет.
- Домен и сценарии не импортируют FastAPI, SQLAlchemy и RabbitMQ. Это проверяет тест границ слоёв.
- Схема `payments`, `outbox`, `webhook_deliveries` описана моделями SQLAlchemy и миграцией Alembic. Сессия по-прежнему создаётся фабрикой на операцию; репозитории берут её у unit of work и сами не делают commit.
- `POST /api/v1/payments` принимает платёж и в одной транзакции пишет строку платежа и outbox. Повтор с тем же телом возвращает тот же платёж. Другое тело с тем же ключом получает `409`.
- `GET /api/v1/payments/{payment_id}` возвращает платёж клиента, чей `X-API-Key` его создал.

API не публикует сообщения в RabbitMQ и не вызывает шлюз. Пока брокер недоступен, проверка готовности смотрит только на PostgreSQL.

## Слои

| Каталог | Ответственность |
|---|---|
| `app/domain` | Сущности, события и ошибки без фреймворков |
| `app/application` | Сценарии и порты |
| `app/infrastructure` | PostgreSQL, клиент RabbitMQ, HTTP-клиент шлюза, подпись webhook |
| `app/api` | HTTP, схемы, внедрение зависимостей |
| `app/core` | Настройки, логи, хеш API-ключа |

Роутер получает сервис через `Depends`. Сессию базы он не видит.

## Локальный запуск

```bash
python3.12 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
cp .env.example .env
python -m app.main
```

Процесс слушает `127.0.0.1:8077`.

```bash
curl -sS http://127.0.0.1:8077/health/live
curl -sS http://127.0.0.1:8077/health/ready

curl -sS -D - \
  -X POST http://127.0.0.1:8077/api/v1/payments \
  -H 'Content-Type: application/json' \
  -H 'X-API-Key: dev-api-key' \
  -H 'Idempotency-Key: order-12345' \
  -d '{"amount":"1500.50","currency":"RUB","description":"Order payment","metadata":{"order_id":"12345"},"webhook_url":"https://example.com/webhook"}'

curl -sS \
  http://127.0.0.1:8077/api/v1/payments/<payment_id> \
  -H 'X-API-Key: dev-api-key'
```

`dev-api-key` берётся из `.env.example` и годится только локально. Перед общим окружением замените `API_KEYS` и `API_KEY_PEPPER`. Сырой ключ в базу не пишется: в область идемпотентности входит его SHA-256.

Логи пишутся в UTC. Локально это консоль, в `ENVIRONMENT=production` — JSON. Секреты и userinfo в URL из текста ошибок вырезаются.

## Docker Compose

Поднимает PostgreSQL 16, RabbitMQ 3.13, однократную миграцию Alembic и API. Снаружи API доступен на `127.0.0.1:8077`.

```bash
cp .env.example .env
docker compose up --build
```

Пароли из `.env.example` годятся только для локальной машины. При `ENVIRONMENT=production` приложение отказывается стартовать с этим pepper, с паролем базы `payments` и с `guest:guest` у брокера.

## Тесты

```bash
pytest
pytest -m integration   # нужен RUN_INTEGRATION=1 и DATABASE_URL
pytest -m e2e           # нужен RUN_E2E=1 и BASE_URL
```

Обычный `pytest` гоняет модульные тесты. Интеграционные и сквозные пропускаются, пока не заданы флаги.

## Конфигурация

Полный список переменных — в `.env.example`. Обязательный вид `DATABASE_URL`: `postgresql+asyncpg://...`.

## Миграции

Схема живёт в `app/infrastructure/database/models`. Первая ревизия уже лежит в `alembic/versions`. Команды из корня репозитория, с `DATABASE_URL` в окружении:

```bash
alembic upgrade head
alembic downgrade -1
alembic history
alembic revision --autogenerate -m "describe change"
alembic check
```

`upgrade head` применяет миграции. `revision --autogenerate` только готовит файл для следующей правки схемы, его нужно просмотреть. `check` сравнивает модели с базой. Сервис `migrate` в Compose выполняет `alembic upgrade head` до старта API.

Уникальность `Idempotency-Key` — пара `(api_key_hash, idempotency_key)`. Сырой API-ключ в таблицу не пишется. У `outbox.aggregate_id` нет внешнего ключа: таблица общая для разных агрегатов. Захват строк воркером — `SELECT … FOR UPDATE SKIP LOCKED` и lease в `locked_until`.

## Что будет дальше

1. Relay и quorum-очереди. Сценарии пишут outbox и не публикуют в брокер сами.
2. Подключение обработчика к `ProcessPaymentService`, эмулятор шлюза, ретраи и DLQ.
3. Отправка webhook по уже записанной доставке.
4. Сквозные сценарии на Compose.

Сценарии приложения уже проводят платёж до терминального статуса. Создание пишет платёж и outbox в одной транзакции. Завершение пишет новый статус и доставку webhook в одной транзакции. Вызов шлюза стоит между этими транзакциями.
