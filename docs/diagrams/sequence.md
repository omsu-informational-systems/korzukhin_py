# Диаграмма последовательности (Sequence Diagram)

Основной поток: регистрация, обработка свечи, heartbeat.

```mermaid
sequenceDiagram
    autonumber
    participant P as Учебная платформа
    participant K as Apache Kafka
    participant S as sma-crossover-strategy
    participant DB as PostgreSQL

    Note over S,K: Регистрация сервиса при старте
    S->>K: account.registration.request
    K-->>P: Доставка запроса регистрации
    P->>K: account.registration.result (REGISTERED)
    K-->>S: Подтверждение регистрации

    Note over P,S: Обработка закрытой свечи
    P->>K: market.candle.closed (runId, ticker, sequenceNumber)
    K-->>S: Получение события свечи
    S->>S: Проверка дубликата (sourceEventId)
    S->>S: Расчёт SMA-сигнала (BUY/SELL/HOLD)
    S->>DB: Сохранить свечу + рекомендацию + состояние (1 транзакция)
    S->>K: strategy.recommendation.created
    S->>K: Подтверждение прочтения (commit offset)

    Note over S,P: Периодический пульс (каждые 5 секунд)
    S->>K: account.service.heartbeat (status=UP, processedCandles, candleTopics)
    K-->>P: Обновление статуса ONLINE

    Note over S,DB: Перезапуск сервиса
    S->>DB: restore_state() — загрузить окно свечей и позиции
    DB-->>S: Восстановленное состояние (window, position, last_seq)
    S->>K: account.registration.request (повторная регистрация)
```
