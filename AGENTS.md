# Order Processing System — контекст для Codex

## Цель и формат работы
Учебный практический проект для подготовки к собеседованию Senior/Staff Java Engineer. Пользователь работает на Linux, использует Maven, ранее не запускал Kafka через Docker. Общение на русском. Объяснять причины решений, давать конкретные задания, критерии проверки и вопросы для интервью. Не выполнять всё за пользователя без его просьбы: сначала проверить текущий этап и помогать с ошибками. Не считать этап завершённым без проверки. Не удалять данные Docker без согласования.

## Архитектура и план
Стек: Java 21, Spring Boot 3, Spring Kafka, PostgreSQL, Spring Data JPA, Flyway, Docker Compose, JUnit 5, Testcontainers, Maven.
- `order-service/`: REST API, PostgreSQL, Transactional Outbox.
- `order-processor/`: Kafka consumer, Inbox, PostgreSQL.
- Topic `orders`, первоначально 3 partitions; key = orderId.
- Состояния CREATED → PAID → SHIPPED.
- API: POST /orders, POST /orders/{id}/pay, POST /orders/{id}/ship, GET /orders/{id}, GET /orders/{id}/events.
- События: eventId, orderId, sequence, eventType, occurredAt, payload.

Этапы:
1. Kafka в Docker, CLI producer/consumer (текущее задание).
2. Java Producer: key, отсутствие key, явная partition, маршрутизация.
3. Consumer groups: 2/3/5 consumers, распределение partitions.
4. Offsets, manual commit, сбой между DB commit и offset commit, idempotency.
5. Rebalance: join/leave, изменение подписки и числа partitions, callbacks.
6. Sequence ordering, gaps, конкурентная обработка.
7. Transactional Outbox/Inbox, эксперименты со сбоями.
8. Производительность, batch/record listeners, max.poll.records, медленные consumers.

## Уже обсуждённые концепции
- Kafka гарантирует порядок внутри partition, не глобально по topic. Offset локален для partition. При неизменном числе partitions стандартная маршрутизация одинакового сериализованного key направляет его в одну partition; увеличение числа partitions может изменить маршрут. Virtual shards и consistent hashing сами по себе не сохраняют порядок при миграции.
- В одной consumer group partition назначается максимум одному consumer в режиме групповой подписки. `subscribe()` отличается от `assign()`. Spring `@KafkaListener(topics=...)` использует групповую подписку, `topicPartitions` — явное назначение; несколько экземпляров приложения с одинаковым явным назначением не делят partitions автоматически. Spring concurrency может разделить явные partitions между дочерними контейнерами одного экземпляра.
- Rebalance бывает eager/cooperative; commit при revoke не гарантирован. Commit offset означает следующую позицию чтения. После DB commit и до offset commit возможна повторная доставка. При параллельной обработке подтверждать только непрерывный диапазон успешно обработанных offsets. `poll()` возвращает batch, `max.poll.interval.ms` ограничивает интервал между poll.
- Sequence: хранить last_sequence в БД, применять только ожидаемое событие, дубликаты обрабатывать идемпотентно, gaps сохранять durably в Inbox. Блокировка строки или optimistic locking с retry защищают конкурентные изменения. Sequence назначать авторитетным источником в транзакции с Outbox. Publisher также должен учитывать порядок по aggregate. Inbox: UNIQUE(event_id), UNIQUE(order_id, sequence); конфликт разных eventId для одной sequence — нарушение целостности. Kafka offset можно подтвердить после durable Inbox commit. Sequence не создаёт глобального порядка Kafka.

## Текущее задание №1 — Kafka в Docker
Пока без Java-кода и Maven-модулей. Фактическое состояние репозитория неизвестно: пользователь ещё не прислал результаты выполнения. Сначала проверить существующие файлы и команды, не перезаписывать работу автоматически.

### Структура
```text
order-processing-system/
├── docker-compose.yml
├── .gitignore
├── README.md
└── infra/
    └── kafka/
        └── README.md
```

### docker-compose.yml
```yaml
services:
  kafka:
    image: apache/kafka:4.1.1
    container_name: order-processing-kafka
    hostname: kafka
    ports:
      - "9092:9092"
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"
    volumes:
      - kafka-data:/var/lib/kafka/data
volumes:
  kafka-data:
```
Конфигурация из первоначального задания, не проверена запуском в текущей среде. Проверить фактический `log.dirs` и сохранение данных при пересоздании; при необходимости явно задать `KAFKA_LOG_DIRS: /var/lib/kafka/data`. Для локальной безопасности можно ограничить публикацию порта `127.0.0.1:9092:9092`. Один брокер, KRaft без ZooKeeper, replication factor 1 — не production.

### .gitignore
```gitignore
.idea/
.vscode/
target/
*.log
.env
.DS_Store
```

### Запуск и проверка
```bash
docker --version
docker compose version
docker compose up -d
docker compose ps
docker compose logs -f kafka
```
Ctrl+C завершает просмотр логов, не контейнер.
```bash
docker exec order-processing-kafka /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092
docker exec order-processing-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic orders --partitions 3 --replication-factor 1
docker exec order-processing-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
docker exec order-processing-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders
```
Разобрать PartitionCount, ReplicationFactor, Leader, Replicas, Isr.

### Producer
```bash
docker exec -it order-processing-kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic orders --property parse.key=true --property key.separator=:
```
Ввести:
```text
order-100:ORDER_CREATED
order-101:ORDER_CREATED
order-100:ORDER_PAID
order-102:ORDER_CREATED
order-101:ORDER_PAID
```
Завершить Ctrl+C.

### Consumer
```bash
docker exec -it order-processing-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders --from-beginning --property print.key=true --property print.partition=true --property print.offset=true
```
Сравнить порядок внутри partitions и между ними. Проверить маршрутизацию одинаковых ключей.

### Эксперименты
A. Дважды запустить CLI consumer с `--from-beginning`, каждый раз без фиксированного `--group`. Почему сообщения читаются снова? Уточнение: `--from-beginning` не перематывает уже сохранённые offsets существующей группы; это выбор начальной позиции при отсутствии подходящего committed offset.

B. Запустить consumer без `--from-beginning` и без фиксированного `--group`, дождаться назначения partitions, затем отправить новые сообщения. Почему старые не выводятся?

C. Посмотреть конечные offsets:
```bash
docker exec order-processing-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic orders
```
Почему offset 5 в разных partitions обозначает разные позиции? Конечный offset — следующая позиция, не обязательно количество доступных записей.

### Последнее обсуждение: listeners и Docker
Пользователь спросил, будет ли работать `KAFKA_LISTENERS: PLAINTEXT://localhost:9092,CONTROLLER://localhost:9093`.
- `listeners` — адреса bind; пустой host означает bind на всех интерфейсах, localhost — loopback внутри контейнера.
- `advertised.listeners` — адреса из metadata, по которым клиенты подключаются к брокеру.
- При bind только на localhost опубликованный Docker порт обычно недоступен с хоста; CLI через docker exec может подключаться к loopback, если брокер запустился.
- Важное уточнение к предыдущему ответу: в нашей конфигурации quorum voters использует `1@kafka:9093`, а `kafka` разрешается в сетевой IP контейнера. Если controller слушает только localhost, quorum-соединение может не работать и запуск брокера может сорваться. Для чистого эксперимента менять только PLAINTEXT listener, оставив CONTROLLER на всех интерфейсах.
- Java-приложение на Linux-хосте использует localhost:9092. Приложение в другом контейнере потребует отдельного внутреннего advertised listener, например kafka:29092.
- Проверка через docker exec не доказывает доступность с хоста. Для проверки хостового порта можно использовать `nc -vz localhost 9092` (TCP, не проверяет Kafka protocol), а для полной проверки — Kafka CLI на хосте или будущий Java client.

### Критерии приёмки
- [ ] Создана структура проекта.
- [ ] Kafka запущена через Docker Compose.
- [ ] Брокер отвечает на запрос API versions.
- [ ] Topic orders имеет 3 partitions и replication factor 1.
- [ ] Producer отправляет key/value.
- [ ] Consumer читает сообщения.
- [ ] Видны partition и offset.
- [ ] Проведены эксперименты A/B/C.
- [ ] Корневой README содержит назначение, требования, команды запуска/остановки (`docker compose down`, без `-v`) и создания topic.

### Вопросы для самопроверки
1. Чем Topic отличается от Partition?
2. Offset глобальный или локальный?
3. Какие гарантии порядка даёт Kafka?
4. Что происходит с сообщениями с одинаковым key?
5. Почему повторное чтение с --from-beginning возможно и когда оно не произойдёт?
6. Что будет с пятью consumers одной группы при трёх partitions?

### Что проверить перед переходом к этапу 2
Получить `docker compose ps`, describe topic, вывод consumer с partition/offset, результаты экспериментов и ответы на вопросы. Разобрать ошибки. Только после этого переходить к Java Producer. Не считать команды выполненными заранее.
