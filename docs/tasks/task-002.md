# Задание №2. Java Kafka Producer

## Цель задания

Научиться отправлять сообщения в Kafka из Java и разобраться в механизме выбора партиции.

На этом этапе используем **нативный Kafka Java Client без Spring Boot**, чтобы изучить непосредственно Kafka Producer API.

## 2.1. Подключение зависимости

Добавь зависимость в `order-service/pom.xml`.

```xml
<dependencies>
    <dependency>
        <groupId>org.apache.kafka</groupId>
        <artifactId>kafka-clients</artifactId>
        <version>4.1.1</version>
    </dependency>
</dependencies>
```

## 2.2. Реализация Producer

Создай класс `OrderEventPublisher`. Запускай эксперименты из `Main.java`.

```text
order-service/src/main/java/ru/code4fun/study/
└── producer/
    └── OrderEventPublisher.java
```

### Классы Kafka

- `KafkaProducer<String, String>`
- `ProducerRecord<String, String>`
- `ProducerConfig`
- `RecordMetadata`
- `StringSerializer`

### Настройки producer

| Параметр | Значение |
|---|---|
| `bootstrap.servers` | `localhost:9092` |
| `key.serializer` | `StringSerializer` |
| `value.serializer` | `StringSerializer` |
| `acks` | `all` |

### Требования к реализации

- Создавать один экземпляр `KafkaProducer` на весь запуск.
- Использовать `try-with-resources`.
- Отправлять сообщения через `send()`.
- Получать `RecordMetadata` через `Future.get()`.
- Выводить результат отправки каждого сообщения.

### Пример вывода

```text
key=order-100 value=ORDER_CREATED partition=1 offset=0
key=order-101 value=ORDER_CREATED partition=2 offset=0
key=order-100 value=ORDER_PAID    partition=1 offset=1
```

Значения partition и offset здесь условные.

## 2.3. Эксперимент A — отправка с ключом

Отправь следующие сообщения в указанном порядке

| № | Key | Value |
|---|---|---|
| 1 | order-100 | ORDER_CREATED |
| 2 | order-101 | ORDER_CREATED |
| 3 | order-102 | ORDER_CREATED |
| 4 | order-100 | ORDER_PAID |
| 5 | order-101 | ORDER_PAID |
| 6 | order-102 | ORDER_PAID |
| 7 | order-100 | ORDER_SHIPPED |
| 8 | order-101 | ORDER_SHIPPED |
| 9 | order-102 | ORDER_SHIPPED |

Используй следующий конструктор.

```java
new ProducerRecord<>(topic, key, value)
```

**Что проверить:**

- Распределение разных ключей по партициям.
- Попадание одинаковых ключей в одну партицию.
- Порядок событий одного заказа.
- Изменение offsets.

## 2.4. Эксперимент B — отправка без ключа

Отправь 30 сообщений от `message-1` до `message-30`.

```text
message-1
message-2
...
message-30
```

Используй следующий конструктор.

```java
new ProducerRecord<>(topic, value)
```

**Что проверить:**

- Распределение сообщений между партициями.
- Наличие или отсутствие равномерного распределения.
- Изменение распределения при повторном запуске.

## 2.5. Эксперимент C — явное указание партиции

Отправь сообщения с одинаковым ключом, но явно указанными партициями.

| Key | Value | Partition |
|---|---|---:|
| order-200 | ORDER_CREATED | 0 |
| order-200 | ORDER_PAID | 1 |
| order-200 | ORDER_SHIPPED | 2 |

Используй следующий конструктор.

```java
new ProducerRecord<>(topic, partition, key, value)
```

**Что проверить:**

- Приоритет явного указания партиции над маршрутизацией по ключу.
- Возможность сохранения порядка событий одного заказа при такой отправке.

## 2.6. Проверка через CLI Consumer

Проверь результаты всех экспериментов с помощью CLI consumer.

```bash
docker exec -it order-processing-kafka \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic orders \
  --from-beginning \
  --property print.key=true \
  --property print.partition=true \
  --property print.offset=true
```

## Критерии приёмки

- [ ] Подключена зависимость `kafka-clients`.
- [ ] Реализован `OrderEventPublisher`.
- [ ] Producer корректно закрывается.
- [ ] Выводятся partition и offset из `RecordMetadata`.
- [ ] Выполнен эксперимент A.
- [ ] Выполнен эксперимент B.
- [ ] Выполнен эксперимент C.
- [ ] Результаты проверены через CLI consumer.
- [ ] Наблюдения зафиксированы в `docs/tasks/result-002.md`.
