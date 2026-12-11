# SMA Crossover Strategy Service

* **Автор:** Корзухин Михаил / МИБ-401
* **Назначение:** Микросервис стратегии SMA Crossover — формирует торговые сигналы на основе пересечения быстрой и медленной простых скользящих средних по ценам закрытия свечей. Подключается к преподавательской платформе через Apache Kafka.
* **Проектный документ:** [docs/project-description.md](docs/project-description.md)
* **Архитектурные схемы:** [docs/architecture.md](docs/architecture.md)
* **Сценарии использования:** [docs/use-cases.md](docs/use-cases.md)
* **План работ:** [GitHub Projects](https://github.com/orgs/omsu-informational-systems/projects/2/views/1)

## Требования к окружению

- Docker 20.10+ для запуска через контейнер.
- Python 3.11.x для локального запуска без Docker.
- Порт `8000` должен быть свободен.

## Переменные окружения

Переменные окружения задаются в файле `.env`. Пример конфигурации — в `.env.example`.

Файл `.env` содержит локальные настройки и не добавляется в репозиторий. Файл `.env.example` хранится в репозитории как шаблон.
`.dockerignore` исключает локальные секреты и виртуальное окружение из контекста сборки Docker.

| Переменная | По умолчанию | Описание |
|---|---|---|
| `SERVICE_NAME` | `sma-crossover-strategy` | Имя сервиса |
| `APP_VERSION` | `1.0.0` | Версия сервиса |
| `PORT` | `8000` | Порт HTTP-сервера |
| `SMA_FAST_PERIOD` | `10` | Период быстрой SMA |
| `SMA_SLOW_PERIOD` | `30` | Период медленной SMA; должен быть больше Fast |
| `KAFKA_BOOTSTRAP_SERVERS` | — | Адрес Kafka-брокера, задаётся в `.env` |
| `KAFKA_SECURITY_PROTOCOL` | `SASL_SSL` | Протокол подключения Kafka |
| `KAFKA_SASL_MECHANISM` | `SCRAM-SHA-256` | Механизм аутентификации Kafka |
| `KAFKA_AUTO_OFFSET_RESET` | `earliest` | Позиция чтения при отсутствии сохранённого offset: `earliest` — с начала доступной истории, `latest` — только новые сообщения |
| `KAFKA_USERNAME` | — | Выданный Kafka key, используемый как логин; должен совпадать с `ACCOUNT_SECRET_KEY` |
| `KAFKA_PASSWORD` | — | Отдельный пароль Kafka (secret), не значение `ACCOUNT_SECRET_KEY` |
| `ACCOUNT_SECRET_KEY` | — | Выданный Kafka key (логин), который передаётся в поле `secretKey`; не Kafka-пароль |
| `ACCOUNT_ID` | — | Уникальный идентификатор аккаунта |
| `ACCOUNT_NAME` | — | Имя аккаунта в интерфейсе платформы |
| `GROUP_ID` | — | Идентификатор учебной группы |
| `STRATEGY_ID` | — | Идентификатор стратегии на платформе |
| `KAFKA_GROUP_ID` | — | ID группы потребителя Kafka; у каждого студента свой |
| `KAFKA_TOPIC_REG_REQUEST` | `account.registration.request` | Топик запросов регистрации |
| `KAFKA_TOPIC_REG_RESULT` | `account.registration.result` | Топик результатов регистрации |
| `KAFKA_TOPIC_CANDLE_CLOSED` | `market.candle.closed` | Свечной Kafka-топик (согласуйте с преподавателем — может быть `market.candle.internal`); тип события — `market.candle.closed` |
| `KAFKA_TOPIC_RECOMMENDATION` | `strategy.recommendation.created` | Топик торговых рекомендаций |
| `KAFKA_TOPIC_HEARTBEAT` | `account.service.heartbeat` | Топик heartbeat |

Автоматический commit отключён в коде: offset подтверждается вручную после обработки события, чтобы необработанные сообщения могли быть доставлены повторно.

## Структура проекта

```
├── .dockerignore
├── .env.example
├── .gitignore
├── Dockerfile
├── README.md
├── requirements.txt
├── app/
│   ├── main.py                          # Точка входа
│   └── src/
│       ├── api/
│       │   ├── router.py                # Эндпоинты /health и /signals
│       │   └── schemas.py               # Pydantic-схемы запроса/ответа
│       ├── core/
│       │   └── config.py                # Конфигурация из переменных окружения
│       ├── domain/
│       │   ├── entities.py              # Схемы сообщений платформы
│       │   └── sma.py                   # Алгоритм SMA Crossover + SmaStateRegistry
│       └── infrastructure/
│           └── kafka_worker.py          # Подключение к Kafka
├── docs/
│   ├── project-description.md
│   ├── architecture.md                  # Контекстная и компонентная схемы (C4)
│   └── use-cases.md                     # Сценарии использования
└── tests/
    ├── test_strategy.py                 # Тесты алгоритма и API
    └── test_lab4_strategy.py            # Тесты стратегии (лаб. 4)
```

## Сборка и запуск в Docker

Первичная сборка и запуск контейнера выполняются в ЛР1. Для проверки ЛР2 используйте этот же запущенный контейнер — повторно собирать образ и запускать второй контейнер не нужно.

1. Если `.env` ещё не существует, создать его из шаблона. Не перезаписывайте уже настроенный `.env`:

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
```

2. Заполнить необходимые переменные окружения (особенно `KAFKA_USERNAME`, `KAFKA_PASSWORD`, `ACCOUNT_SECRET_KEY`).

3. Собрать образ:

```powershell
docker build -t sma-crossover-strategy:latest .
```
4. Запустить контейнер:

```powershell
docker run --rm -d -p 8000:8000 --env-file .env --name sma-crossover-strategy sma-crossover-strategy:latest
```

Проверка состояния:

```powershell
curl.exe -i http://localhost:8000/health
```

Документация API: `http://localhost:8000/docs`

Остановка контейнера:

```powershell
docker stop sma-crossover-strategy
```

Изменения `.env` применяются только при создании контейнера. После изменения конфигурации пересоздайте контейнер; простой `docker restart` не перечитывает `--env-file`.

## Пример запроса к API

Для проверки на коротком примере запустите контейнер с уменьшенными периодами:

```powershell
docker run --rm -d -p 8000:8000 --env-file .env -e SMA_FAST_PERIOD=2 -e SMA_SLOW_PERIOD=3 --name sma-crossover-strategy sma-crossover-strategy:latest
```

Отправьте запрос (4 свечи, ожидаемый сигнал — `BUY`):

```json
{
  "symbol": "TEST",
  "candles": [
    {"timestamp": "2026-01-01T00:00:00Z", "open": 5, "high": 5, "low": 5, "close": 5, "volume": 1},
    {"timestamp": "2026-01-01T00:01:00Z", "open": 4, "high": 4, "low": 4, "close": 4, "volume": 1},
    {"timestamp": "2026-01-01T00:02:00Z", "open": 3, "high": 3, "low": 3, "close": 3, "volume": 1},
    {"timestamp": "2026-01-01T00:03:00Z", "open": 6, "high": 6, "low": 6, "close": 6, "volume": 1}
  ]
}
```

Ожидаемый ответ (HTTP 200):

```json
{
  "signal_id": "<uuid>",
  "symbol": "TEST",
  "action": "BUY",
  "timestamp": "2026-01-01T00:03:00Z",
  "confidence": 1.0,
  "fast_sma": 4.5,
  "slow_sma": 4.333333333333333
}
```

При стандартных периодах (Fast=10, Slow=30) передавайте не менее 31 свечи.

### Проверка Kafka (ЛР2)

После запуска проверьте логи:

```powershell
docker logs -f sma-crossover-strategy
```

Для успешного подключения ожидаются сообщения о подтверждённой регистрации (`Регистрация подтверждена`) и подписке (`Подписка на свечи: ...`). Тема подписки должна совпадать с темой, назначенной преподавателем. `market.candle.closed` — тип события внутри сообщения, а не имя Kafka-топика.

Получение свечей проверяется по строкам вида `ticker=... seq=...`. Один только ответ `200` от `/health` подтверждает состояние сервиса, но не доказывает, что в топик поступают свечи. Запуск HISTORICAL/REALTIME-прогона выполняет преподаватель: попросите запустить прогон после появления в логах подписки и убедитесь, что его тема совпадает с `KAFKA_TOPIC_CANDLE_CLOSED`.

`earliest` читает с наиболее раннего ещё доступного сообщения, если у consumer group нет сохранённой позиции; `latest` начинает с конца и пропускает уже опубликованную историю. Не переключайте существующую группу на `earliest` для большого накопленного топика без согласования: это может запустить обработку большого числа старых свечей.

## Локальный запуск (Windows PowerShell)

```powershell
python -m venv .venv
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

## Тесты

```powershell
docker run --rm sma-crossover-strategy:latest python -m unittest discover -s tests
```

## Подключение к PostgreSQL

```powershell
docker compose up -d postgres
docker compose ps
```
## Сборка базы данных

```powershell
docker compose up -d --build
```

## Остановка контейнеров

```powershell
docker compose down
```

## Проверка всех модульных тестов

При запущенном контейнере `sma-crossover-strategy`:

```powershell
docker exec sma-crossover-strategy python -m unittest discover -s tests -v
```

Или без предварительного запуска сервисов (в одноразовом контейнере):

```powershell
docker compose run --rm --no-deps app python -m unittest discover -s tests -v
```

## База данных и миграции (5 лаба)

Схема PostgreSQL создаётся и обновляется только версионируемыми миграциями Alembic (`alembic/versions/`).

Применить миграции вручную:
```powershell
docker exec sma-crossover-strategy alembic upgrade head
```

Проверить текущую ревизию и таблицы:
```powershell
docker exec sma-crossover-strategy alembic current
'\dt' | docker exec -i sma-postgres sh -c 'psql -U $POSTGRES_USER -d$POSTGRES_DB'
```

## Проверка всех тестов

```powershell
docker exec sma-crossover-strategy python -m unittest discover -s tests -v
```

## Отдельный запуск тестов по лабораторным

```powershell
docker exec sma-crossover-strategy python -m unittest tests/test_lab3_strategy.py -v
docker exec sma-crossover-strategy python -m unittest tests/test_lab4_strategy.py -v
docker exec sma-crossover-strategy python -m unittest tests/test_lab5_persistence.py -v
```