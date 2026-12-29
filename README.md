# Kafka Order Processing

Учебный проект по обработке заказов через Apache Kafka. По плану `order-service` принимает заказы через REST API и публикует события в топик `orders`, а `order-processor` читает их и обновляет состояние заказа в PostgreSQL.

## Требования

Для локального запуска Kafka нужны Docker с Docker Compose v2 и свободный порт `9092`. Kafka CLI входит в образ `apache/kafka:4.1.1`. Для сборки Java-модулей нужны JDK 25 и Maven.

## Запуск Kafka

Выполняйте команды из корня проекта.

```bash
docker compose up -d
docker compose ps
```

Брокер доступен с хоста по адресу `localhost:9092`.

## Создание топика orders

Автоматическое создание топиков отключено. После запуска брокера создайте топик с тремя партициями и фактором репликации 1 для одного брокера.

```bash
docker exec order-processing-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic orders \
  --partitions 3 --replication-factor 1
```

Проверьте, что в выводе указаны `PartitionCount: 3` и `ReplicationFactor: 1`.

```bash
docker exec order-processing-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --describe --topic orders
```

## Остановка Kafka

```bash
docker compose down
```

Команда удаляет контейнер, но сохраняет данные Kafka в именованном томе `kafka-data`.
