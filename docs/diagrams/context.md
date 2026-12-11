# Контекстная схема (System Context)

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
