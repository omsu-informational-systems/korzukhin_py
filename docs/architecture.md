# Архитектурные схемы сервиса (C4 Model)

Отдельные файлы схем: [diagrams/context.md](diagrams/context.md) · [diagrams/components.md](diagrams/components.md) · [diagrams/sequence.md](diagrams/sequence.md) · [diagrams/use-cases.md](diagrams/use-cases.md)

---

## 1. Контекстная схема (System Context)

Схема отражает место сервиса торговой стратегии в окружении платформы, пользователей и внешних систем, а также направление и назначение каждого взаимодействия.

```mermaid
flowchart TB
    Student["Разработчик / Оператор\n(Студент)"]
    Teacher["Владелец платформы\n(Преподаватель)"]

    subgraph Infra ["Внешняя инфраструктура"]
        Service["Сервис торговой стратегии\n(sma-crossover-strategy)"]
        Kafka[("Брокер сообщений\nApache Kafka\nomsu.7bits.it:9094")]
        Platform["Преподавательская\nплатформа"]
        MarketProvider["Внешний поставщик\nрыночных данных"]
    end

    Student -- "Настраивает .env,\nзапускает Docker,\nпроверяет GET /health и логи" --> Service
    Teacher -- "Управляет прогонами (replay),\nтемами и портфелями через UI" --> Platform
    MarketProvider -- "Поставляет исторические\nи текущие свечи" --> Platform

    Service -- "1. Публикует запрос регистрации\n(account.registration.request)" --> Kafka
    Service -- "2. Публикует пульс раз в 5 сек\n(account.service.heartbeat)" --> Kafka
    Service -- "3. Публикует торговые сигналы\n(strategy.recommendation.created)" --> Kafka

    Kafka -- "4. Доставляет результат регистрации\n(account.registration.result)" --> Service
    Kafka -- "5. Доставляет market.candle.closed\nиз выбранного топика свечей" --> Service

    Platform <-->|"Читает запросы/рекомендации,\nпубликует свечи и расчёты портфелей"| Kafka
```

---

## 2. Крупноузловая компонентная схема (Component Diagram)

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
