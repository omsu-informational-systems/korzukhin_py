# SMA Crossover Strategy Service

* **Автор:** Корзухин Михаил / МИБ-401
* **Назначение:** Микросервис стратегии SMA Crossover — формирует торговые сигналы на основе пересечения быстрой и медленной простых скользящих средних по ценам закрытия свечей. Подключается к преподавательской платформе через Apache Kafka. Состояние стратегии хранится в PostgreSQL и восстанавливается после перезапуска.
* **Проектный документ:** [docs/project-description.md](docs/project-description.md)
* **Архитектурные схемы (ЛР2):** [docs/architecture.md](docs/architecture.md)
  * [Контекстная схема](docs/diagrams/context.md)
  * [Компонентная схема](docs/diagrams/components.md)
* **Сценарии использования (ЛР3):** [docs/use-cases.md](docs/use-cases.md)
  * [Диаграмма вариантов использования](docs/diagrams/use-case-diagram.md)
  * [Диаграмма последовательности](docs/diagrams/sequence.md)
* **Сценарии использования:** [docs/use-cases.md](docs/use-cases.md)
* **План работ:** [GitHub Projects](https://github.com/orgs/omsu-informational-systems/projects/2/views/1)

## Требования к окружению

- Docker 24.0+ и Docker Compose для запуска через контейнер.
- Python 3.11.x для локального запуска без Docker.
- Порт `8000` должен быть свободен.

## Переменные окружения

Переменные окружения задаются в файле `.env`. Пример конфигурации — в `.env.example`.

Файл `.env` содержит локальные настройки и не добавляется в репозиторий. `.dockerignore` исключает локальные секреты и виртуальное окружение из контекста сборки Docker.

| Переменная | По умолчанию | Описание |
|---|---|---|
| `SERVICE_NAME` | `sma-crossover-strategy` | Имя сервиса |
| `APP_VERSION` | `1.0.0` | Версия сервиса |
| `PORT` | `8000` | Порт HTTP-сервера |
| `SMA_FAST_PERIOD` | `10` | Период быстрой SMA |
| `SMA_SLOW_PERIOD` | `30` | Период медленной SMA; должен быть больше Fast |
| `KAFKA_BOOTSTRAP_SERVERS` | — | Адрес Kafka-брокера |
| `KAFKA_SECURITY_PROTOCOL` | `SASL_SSL` | Протокол подключения Kafka |
| `KAFKA_SASL_MECHANISM` | `SCRAM-SHA-256` | Механизм аутентификации Kafka |
| `KAFKA_AUTO_OFFSET_RESET` | `earliest` | Позиция чтения при отсутствии offset |
| `KAFKA_USERNAME` | — | Kafka key (логин) |
| `KAFKA_PASSWORD` | — | Kafka secret (пароль) |
| `ACCOUNT_SECRET_KEY` | — | Kafka key, передаётся в поле `secretKey` |
| `ACCOUNT_ID` | — | Уникальный идентификатор аккаунта |
| `ACCOUNT_NAME` | — | Имя аккаунта в интерфейсе платформы |
| `GROUP_ID` | — | Идентификатор учебной группы |
| `STRATEGY_ID` | — | Идентификатор стратегии |
| `KAFKA_GROUP_ID` | — | ID группы потребителя Kafka |
| `KAFKA_TOPIC_CANDLE_CLOSED` | `market.candle.closed` | Свечной топик (согласуйте с преподавателем) |
| `DB_HOST` | `localhost` | Хост PostgreSQL |
| `DB_PORT` | `5432` | Порт PostgreSQL |
| `POSTGRES_DB` | `smastrategy` | Имя базы данных |
| `POSTGRES_USER` | `postgres` | Пользователь PostgreSQL |
| `POSTGRES_PASSWORD` | — | Пароль PostgreSQL |

## Структура проекта

```
├── .env.example
├── .dockerignore
├── .gitignore
├── Dockerfile
├── docker-compose.yml
├── alembic.ini
├── requirements.txt
├── README.md
├── alembic/
│   └── versions/
│       └── 0001_initial_schema.py       # Миграция схемы БД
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
│           ├── kafka_worker.py          # Подключение к Kafka
│           └── repository.py            # PostgreSQL: сохранение и восстановление состояния
├── docs/
│   ├── project-description.md
│   ├── architecture.md                  # Контекстная и компонентная схемы (C4)
│   └── use-cases.md                     # Сценарии использования
└── tests/
    ├── test_lab3_strategy.py            # Тесты контракта рекомендаций (ЛР3)
    ├── test_lab4_strategy.py            # Тесты торговой стратегии (ЛР4)
    └── test_lab5_persistence.py         # Интеграционные тесты PostgreSQL (ЛР5)
```

## Сборка и запуск

### С PostgreSQL

```powershell
docker compose up -d --build
```

Применить миграции:

```powershell
docker exec sma-crossover-strategy alembic upgrade head
```

Проверить историю миграций:

```powershell
docker exec sma-crossover-strategy alembic history
```

Проверить, какая миграция применена:

```powershell
docker exec sma-crossover-strategy alembic current
```

Проверка таблиц:

```powershell
docker exec sma-postgres psql -U postgres -d smastrategy -c "\dt"
```

Проверка совпадения идентификаторов source_event_id:

```powershell
docker exec sma-postgres psql -U postgres -d smastrategy -c "SELECT r.source_event_id, c.source_event_id FROM recommendations r JOIN candles c ON r.source_event_id = c.source_event_id LIMIT 10;"
```

Остановить (2 способа):

```powershell
docker compose down
```

```powershell
docker stop sma-postgres
```

Перезапуск сервиса:

```powershell
docker compose restart app
```

### Без PostgreSQL

Если `.env` ещё не существует, создать его из шаблона. Не перезаписывайте уже настроенный `.env`:

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
```

Собрать:

```powershell
docker build -t sma-crossover-strategy:latest .
```

Запустить:

```powershell
docker run --rm -d -p 8000:8000 --env-file .env --name sma-crossover-strategy sma-crossover-strategy:latest
```

Остановить:

```powershell
docker stop sma-crossover-strategy
```

Проверка состояния:

```powershell
curl.exe -i http://localhost:8000/health
```

Посмотреть логи контейнера:

```powershell
docker logs --tail 200 sma-crossover-strategy
```

Документация API: `http://localhost:8000/docs`

## Тесты

Все тесты (модульные запускаются без PostgreSQL, интеграционные пропускаются если БД недоступна):

```powershell
docker exec sma-crossover-strategy python -m unittest discover -s tests -v
```

По лабораторным:

3 лабa:

```powershell
docker exec sma-crossover-strategy python -m unittest tests/test_lab3_strategy.py -v
```

4 лаба:

```powershell
docker exec sma-crossover-strategy python -m unittest tests/test_lab4_strategy.py -v
```

5 лаба:

```powershell
docker exec sma-crossover-strategy python -m unittest tests/test_lab5_persistence.py -v
```

## Пример запроса к POST /signals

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

Запустите с `SMA_FAST_PERIOD=2 SMA_SLOW_PERIOD=3` — ожидаемый сигнал `BUY`. При стандартных периодах (Fast=10, Slow=30) передавайте не менее 31 свечи.