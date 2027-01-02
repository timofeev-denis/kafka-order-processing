package ru.code4fun.study;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Comparator;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeoutException;

public class OrderEventPublisher implements AutoCloseable {

    public static final String ORDERS_TOPIC = "orders";
    public static final String EMPTY_KEY = "empty";
    private static final Logger LOGGER = LoggerFactory.getLogger(OrderEventPublisher.class);
    private final KafkaProducer<String, String> kafkaProducer;

    public OrderEventPublisher() {
        Properties properties = new Properties();
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        properties.put(ProducerConfig.ACKS_CONFIG, "all");
        properties.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 5000);

        this.kafkaProducer = new KafkaProducer<>(properties);
    }

    public RecordMetadata send(String event) throws ExecutionException, InterruptedException, TimeoutException {
        ProducerRecord<String, String> record = new ProducerRecord<>(ORDERS_TOPIC, event);
        return _sendAndWaitForResponse(record, EMPTY_KEY);
    }

    public RecordMetadata send(String orderId, String event) throws ExecutionException, InterruptedException, TimeoutException {
        ProducerRecord<String, String> record = new ProducerRecord<>(ORDERS_TOPIC, orderId, event);
        return _sendAndWaitForResponse(record, orderId);
    }

    public RecordMetadata send(int partition, String orderId, String event) throws ExecutionException, InterruptedException, TimeoutException {
        ProducerRecord<String, String> record = new ProducerRecord<>(ORDERS_TOPIC, partition, orderId, event);
        return _sendAndWaitForResponse(record, orderId);
    }

    public Future<RecordMetadata> sendAsync(String event) {
        ProducerRecord<String, String> record = new ProducerRecord<>(ORDERS_TOPIC, event);
        return kafkaProducer.send(record);
    }

    public Future<RecordMetadata> sendAsyncUsingCallback(String event) {
        ProducerRecord<String, String> record = new ProducerRecord<>(ORDERS_TOPIC, event);
        return kafkaProducer.send(record, (metadata, exception) -> {
            if (exception != null) {
                LOGGER.error("Failed to send event={}", record.value(), exception);
                return;
            }
            LOGGER.info("key={} value={} partition={} offset={}", record.key(), record.value(), metadata.partition(), metadata.offset());
        });
    }

    public void flush() {
        kafkaProducer.flush();
    }

    public void printMetrics() {
// batch-size-avg | Средний размер batch в байтах
// batch-size-max | Максимальный размер batch
// records-per-request-avg | Среднее количество записей в ProduceRequest
// record-send-total | Количество отправленных записей
// record-retry-total | Количество повторных отправок записей
// record-error-total | Количество записей с ошибками
// record-queue-time-avg | Среднее время ожидания batch в очереди
// request-latency-avg | Средняя задержка запросов
        List<String> desiredMetricNames = List.of("batch-size-avg",
                "batch-size-max",
                "records-per-request-avg",
                "record-send-total",
                "record-retry-total",
                "record-error-total",
                "record-queue-time-avg",
                "request-latency-avg");

        kafkaProducer.metrics().entrySet()
                .stream()
                .filter(e -> "producer-metrics".equals(e.getKey().group()))
                .filter(e -> desiredMetricNames.contains(e.getKey().name()))
                .sorted(Comparator.comparing(e -> e.getKey().name()))
                .forEach(e -> LOGGER.info("{}: {}", e.getKey().name(), e.getValue().metricValue()));
    }

    private RecordMetadata _sendAndWaitForResponse(ProducerRecord<String, String> record, String key)
            throws InterruptedException, ExecutionException, TimeoutException {

        Future<RecordMetadata> future = kafkaProducer.send(record);
        RecordMetadata metadata = future.get();
        LOGGER.info("key={} value={} partition={} offset={}", key, record.value(), metadata.partition(), metadata.offset());
        return metadata;
    }

    @Override
    public void close() {
        kafkaProducer.close();
    }
}
