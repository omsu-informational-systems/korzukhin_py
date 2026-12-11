# Компонентная схема (Component Diagram)

Внутренняя структура сервиса с разделением зон ответственности и основных потоков данных.

```mermaid
flowchart TB
    subgraph External ["Внешняя среда"]
        KafkaBroker[("Apache Kafka\nomsu.7bits.it:9094")]
        Postgres[("PostgreSQL\nsmastrategy")]
        Admin["Оператор / Мониторинг"]
    end

    subgraph App ["Контейнер сервиса: sma-crossover-strategy (Python / FastAPI)"]

        subgraph API ["Слой API"]
            HttpRouter["FastAPI Router\n(app/src/api/router.py)\nHTTP GET /health\nHTTP POST /signals"]
        end

        subgraph Infra ["Слой Infrastructure"]
            KafkaWorker["KafkaWorker\n(app/src/infrastructure/kafka_worker.py)\nSASL_SSL подключение,\nрегистрация, heartbeat,\nчтение свечей,\nпубликация рекомендаций,\nручной commit offset"]
            Repo["StrategyRepository\n(app/src/infrastructure/repository.py)\nСохранение свечей,\nрекомендаций и состояния\nв одной транзакции;\nвосстановление после перезапуска"]
        end

        subgraph Core ["Слой Core"]
            Config["AppConfig\n(app/src/core/config.py)\nЗагрузка и валидация\nпеременных окружения"]
        end

        subgraph Domain ["Слой Domain"]
            SmaLogic["SmaState / SmaStateRegistry\n(app/src/domain/sma.py)\nРасчёт сигнала BUY/SELL/HOLD,\nуправление позицией,\nфильтр торговых сессий"]
            Entities["MessageEnvelope /\nCandleClosedPayload /\nRecommendationPayload\n(app/src/domain/entities.py)\nСхемы сообщений платформы"]
        end

    end

    Admin -- "GET /health\nPOST /signals" --> HttpRouter
    HttpRouter -- "Читает статус подключения" --> KafkaWorker
    HttpRouter -- "Вызывает расчёт сигнала" --> SmaLogic
    HttpRouter -- "Читает конфигурацию" --> Config

    KafkaBroker <-->|"SASL_SSL:\nсвечи, регистрация,\nрекомендации, heartbeat"| KafkaWorker

    KafkaWorker -- "Передаёт CandleClosedPayload" --> SmaLogic
    KafkaWorker -- "Формирует / разбирает конверты" --> Entities
    KafkaWorker -- "Читает конфигурацию" --> Config
    KafkaWorker -- "Сохраняет и восстанавливает состояние" --> Repo

    SmaLogic -- "action, confidence, positionEffect" --> KafkaWorker
    Repo <--> Postgres
```
