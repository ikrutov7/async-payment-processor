# Сервис процессинга платежей

Асинхронный сервис приёма и проведения платежей. HTTP API принимает команду на создание платежа и отдаёт его текущее состояние. Отдельный процесс публикует строки outbox в RabbitMQ после commit. Другой процесс читает `payments.new`, проводит платёж через эмулятор шлюза и записывает задачу webhook. Сам HTTP-вызов webhook подключается следующим этапом.

## Что уже работает

- `GET /health/live` — процесс запущен.
- `GET /health/ready` — процесс отвечает и база выполняет `SELECT 1`. Если базы нет, ответ `503`, без строки подключения в теле.
- Настройки читаются из окружения через Pydantic Settings.
- Сессия SQLAlchemy создаётся на операцию, общего сеанса нет.
- Домен и сценарии не импортируют FastAPI, SQLAlchemy и RabbitMQ. Это проверяет тест границ слоёв.
- Схема `payments`, `outbox`, `webhook_deliveries` описана моделями SQLAlchemy и миграцией Alembic. Сессия по-прежнему создаётся фабрикой на операцию; репозитории берут её у unit of work и сами не делают commit.
- `POST /api/v1/payments` принимает платёж и в одной транзакции пишет строку платежа и outbox. Повтор с тем же телом возвращает тот же платёж. Другое тело с тем же ключом получает `409`.
- `GET /api/v1/payments/{payment_id}` возвращает платёж клиента, чей `X-API-Key` его создал.

API не подключается к RabbitMQ и не вызывает шлюз. Проверка готовности смотрит только на PostgreSQL.

## RabbitMQ

Три durable direct-exchange и три durable quorum-очереди. Сообщения публикуются с `persist=True`, канал включает publisher confirms. Консьюмер подтверждает доставку вручную (`AckPolicy.MANUAL`) и держит prefetch. Соединение — robust: после обрыва FastStream поднимает его снова и восстанавливает объявления с `robust=True`.

| Обмен | Очередь | Ключ | Куда уходит сообщение после очереди |
|---|---|---|---|
| `payments.exchange` | `payments.new` | `payment.created` | При reject или исчерпании `x-delivery-limit` — в `payments.dlq` |
| `payments.retry.exchange` | `payments.retry` | `payment.retry` | По TTL — обратно в `payments.new` |
| `payments.dlx` | `payments.dlq` | `payment.failed` | Остаётся в DLQ |

Повтор обработки сообщения не делает `nack(requeue=true)`. Консьюмер публикует новую копию в `payments.retry` с тем же `event_id`, `correlation_id` и payload, заголовком `x-attempt` и TTL `base * 2^(attempt - 1)`. База по умолчанию 5 секунд, потолок 300 секунд. Он дожидается confirm и только потом подтверждает оригинал. Очередь retry имеет тот же потолок TTL и dead-letter обратно на `payment.created`. После третьей неудачи (`RABBITMQ_MAX_ATTEMPTS`, максимум 3) копия публикуется в `payments.dlq` и остаётся там: у DLQ нет своего dead-letter и нет TTL. Невалидное тело и прочие постоянные ошибки уходят в DLQ сразу. Временная ошибка, включая недоступность шлюза, проходит через retry. Если повторную публикацию брокер не подтвердил, оригинал отклоняется с `requeue=false` и один раз попадает в DLQ через dead-letter основной очереди. `x-delivery-limit` на quorum-очереди обрывает цикл, если процесс падает до ACK.

Ручной повтор из DLQ публикует сохранённый конверт снова в `payments.new` с `x-attempt=0`. Автоматически DLQ никто не читает. Отклонённый платёж (`failed` у шлюза) сообщением не повторяется: строка уже терминальная, и сообщение подтверждается.

Строка outbox `payment.processing_requested` на брокере становится конвертом `payment.created`: `event_id` — id строки outbox, `correlation_id` — id платежа, `payload` — тело доменного события. Тип `webhook.delivery_requested` этот издатель не принимает.

Объявить топологию, не начиная чтение очереди:

```bash
python -m app.worker
```

Процесс подключается, объявляет обменники и очереди и завершается. API для этого не нужен. Чтение очереди — отдельный процесс `python -m app.consumer`. Повторная доставка (`redelivered`) снова попадает в обработчик. Если эффект уже зафиксирован, обработчик только подтверждает сообщение. Если обработчик бросает ошибку, сообщение уходит в retry с TTL, а не в бесконечный requeue.

## Публикация outbox

`POST /api/v1/payments` по-прежнему пишет платёж и строку outbox в одной транзакции и сам в брокер не ходит. Публикует отдельный процесс:

```bash
python -m app.relay
```

Он объявляет топологию и крутит пакеты. `SIGINT` и `SIGTERM` дают текущему пакету завершиться, затем закрывают брокер и пул PostgreSQL.

На каждый пакет:

1. `SELECT … FOR UPDATE SKIP LOCKED` забирает не больше `OUTBOX_BATCH_SIZE` строк: `pending` с наступившим `next_attempt_at` или `processing` с истёкшим `locked_until`.
2. Строки получают `processing`, `locked_by` и `locked_until`. Транзакция захвата фиксируется.
3. Публикация в RabbitMQ идёт уже без открытой транзакции и ждёт publisher confirm.
4. Подтверждение брокера — отдельная транзакция ставит `published`.
5. Ошибка публикации — отдельная транзакция возвращает строку в `pending`, увеличивает `attempts` и ставит `next_attempt_at` по экспоненте: 1, 2, 4, … секунды, потолок `OUTBOX_BACKOFF_CAP_SECONDS`.

Захват берёт только `payment.processing_requested`. Строки `webhook.delivery_requested` остаются в таблице до своего диспетчера. Доставка at-least-once: если процесс умер после confirm и до `published`, следующий издатель после истечения lease опубликует тот же `event_id` ещё раз. Консьюмер записывает этот `event_id` в `processed_events` в той же транзакции, что и эффект, и повторное сообщение только подтверждает.

## Три повтора

Это разные операции. У каждой свой счётчик, своя задержка и свой конец.

| Операция | Где живёт состояние | Когда повторяется | Чем заканчивается |
|---|---|---|---|
| Обработка сообщения `payment.created` | заголовок `x-attempt` и очереди RabbitMQ | временная ошибка, формула `base * 2^(attempt - 1)`, не больше 3 попыток | `payments.dlq`, затем только ручной повтор |
| Публикация outbox | колонки `attempts` и `next_attempt_at` | брокер не подтвердил публикацию, та же формула с потолком `OUTBOX_BACKOFF_CAP_SECONDS` | строка становится `published`; в DLQ платежей она не попадает |
| Отправка webhook | колонки `attempts` и `next_attempt_at` | HTTP 5xx, 408, 429, таймаут, DNS и обрыв, максимум 3 попытки | `succeeded` или `failed` в PostgreSQL; RabbitMQ не участвует |

Постоянная ошибка сообщения (битое тело, неизвестный платёж) не ждёт таймера. Постоянная ошибка webhook (HTTP 4xx кроме 408 и 429, небезопасный URL) тоже не ждёт. Повтор публикации outbox не смотрит на статус платежа и не вызывает шлюз.

## Консьюмер платежа

```bash
python -m app.consumer
```

Процесс объявляет топологию и читает `payments.new`. API к RabbitMQ не подключается. Эмулятор шлюза — реализация порта `PaymentGateway`, консьюмер её не создаёт сам: сборка процесса передаёт `FakePaymentGateway` в сервис.

На каждое сообщение `payment.created`:

1. Проверить `event_id`. Если он уже есть в `processed_events`, шлюз не вызывается.
2. Прочитать платёж. Терминальный статус не меняется; `event_id` всё равно записывается, чтобы повтор не вызвал шлюз.
3. Вызвать шлюз вне транзакции. Эмулятор ждёт случайные 2–5 секунд, с вероятностью 90% возвращает успех и с вероятностью 10% — отклонение.
4. В одной транзакции: `SELECT … FOR UPDATE` платежа, вставка `event_id` (первичный ключ), условный перевод `pending` → `succeeded` или `failed`, задача webhook, если задан `webhook_url`.
5. После commit консьюмер подтверждает сообщение RabbitMQ.

`UNAVAILABLE` от шлюза оставляет платёж `pending` и не пишет inbox. Такое сообщение уходит в TTL-retry. Отклонение шлюза — это терминальный `failed`, а не повторная попытка списания.

Гарантия доставки — at-least-once, не exactly-once. Эффект платежа применяется один раз: уникальный `event_id`, блокировка строки и `UPDATE … WHERE status = 'pending'`. Падение до commit не оставляет результата, и повторная доставка проводит платёж снова. Падение после commit и до ACK не теряет статус: повтор видит inbox или терминальный статус и подтверждает сообщение без второго списания и без второй задачи webhook.

## Webhook worker

```bash
python -m app.webhook_worker
```

Процесс читает таблицу `webhook_deliveries` и не подключается к RabbitMQ. API его не запускает. Задача появляется в той же транзакции, которая переводит платёж в `succeeded` или `failed`.

На пакет:

1. `SELECT … FOR UPDATE SKIP LOCKED` забирает `pending` с наступившим `next_attempt_at` или `processing` с истёкшим `locked_until`.
2. Строки получают `processing` и `locked_until`. Транзакция захвата фиксируется. `attempts` на захвате не растёт.
3. HTTP POST идёт уже без открытой транзакции. Тело — снимок платежа: `event_id`, `event_type`, `payment_id`, `status`, `amount`, `currency`, `processed_at`. Тот же `event_id` уходит в заголовке `X-Webhook-Id` на каждой попытке.
4. Ответ `2xx` ставит `succeeded`. `4xx`, кроме `408` и `429`, сразу ставит `failed`. `5xx`, таймаут, DNS и обрыв соединения планируют повтор с задержкой 1, 2, 4 секунды.
5. После трёх завершённых попыток задача становится `failed`.

Перед соединением клиент отбрасывает `localhost`, частные, link-local и служебные адреса, режет неожиданную схему и userinfo, проверяет все адреса из DNS и открывает сокет только по уже проверенному адресу. Редирект `307`/`308` проверяется заново и ограничен двумя переходами. Схема с `https` на `http` не выполняется.

Доставка at-least-once, не exactly-once. Если процесс умер после ответа `2xx` и до обновления строки, следующий воркер после истечения lease отправит тот же `event_id` ещё раз. Клиент отличает повтор по `event_id`. Если процесс умер до POST, повторная отправка будет одной: попытка на захвате не сгорает.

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

Поднимает PostgreSQL 16, RabbitMQ 3.13, однократную миграцию Alembic, API, издатель outbox, консьюмер платежей и webhook worker. Снаружи API доступен на `127.0.0.1:8077`. API не ждёт RabbitMQ. Консьюмер и издатель ждут базу, брокер и миграцию. Webhook worker ждёт базу и миграцию.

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

Сквозные сценарии на Compose.

Создание пишет платёж и outbox в одной транзакции. Консьюмер пишет терминальный статус, строку `processed_events` и задачу webhook в одной транзакции. Вызов шлюза стоит между чтением платежа и этой записью. HTTP webhook уходит отдельным процессом после commit задачи.
