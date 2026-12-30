package ru.code4fun.study;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.concurrent.ExecutionException;

public class OrderEventPublisher implements AutoCloseable {

    private static final Logger LOGGER = LoggerFactory.getLogger(OrderEventPublisher.class);

    private final KafkaProducer<String, String> kafkaProducer;

    public OrderEventPublisher() {
        Properties properties = new Properties();
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        properties.put(ProducerConfig.ACKS_CONFIG, "all");

        this.kafkaProducer = new KafkaProducer<>(properties);
    }

    public RecordMetadata send(String orderId, String event) throws ExecutionException, InterruptedException {
        RecordMetadata metadata = kafkaProducer.send(new ProducerRecord<>("orders", orderId, event)).get();
        LOGGER.info("key={} value={} partition={} offset={}", orderId, event, metadata.partition(), metadata.offset());
        return metadata;
    }

    @Override
    public void close() {
        kafkaProducer.close();
    }
}
