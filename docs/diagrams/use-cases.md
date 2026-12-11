# Диаграмма вариантов использования (Use Case Diagram)

```mermaid
flowchart LR
    Platform["Учебная платформа\n(через брокер Kafka)"]
    Operator["Оператор /\nМониторинг"]

    subgraph System ["Сервис sma-crossover-strategy"]
        UC1(["UC-1: Регистрация сервиса\nна платформе"])
        UC2(["UC-2: Обработка свечи и публикация\nторговой рекомендации"])
        UC3(["UC-3: Подтверждение работоспособности\n(heartbeat)"])
        UC4(["UC-4: Восстановление после\nразрыва соединения"])
        UC5(["UC-5: Проверка состояния\nсервиса по HTTP"])
    end

    Platform <--> UC1
    Platform <--> UC2
    UC3 --> Platform
    UC4 -.-> Platform
    Operator --> UC5
```
