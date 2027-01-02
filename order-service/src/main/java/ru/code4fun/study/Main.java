package ru.code4fun.study;

import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public class Main {

    private static final Logger LOGGER = LoggerFactory.getLogger(Main.class);

    static void main() throws ExecutionException, InterruptedException, TimeoutException {
        try (var publisher = new OrderEventPublisher()) {
//            publisher.send("Warm-up message");
            long start = System.nanoTime();

//            runSyncWithKeys(publisher);
//            runSyncWithNoKeys(publisher);
//            runAsyncWithFuture(publisher);
//            runAsyncWithCallback(publisher, start);
            runExplicitPartition(publisher);
            long elapsed = System.nanoTime() - start;
            LOGGER.info("Elapsed: {} ms", TimeUnit.NANOSECONDS.toMillis(elapsed));

            publisher.printMetrics();
        }
    }

    private static void runAsyncWithCallback(OrderEventPublisher publisher, long start) {
        for (int i = 1; i <= 30; i++) {
            publisher.sendAsyncUsingCallback("message-" + i);
        }

        long submitted = System.nanoTime();
        publisher.flush();
        long completed = System.nanoTime();
        LOGGER.info("Submission time: {} ms", TimeUnit.NANOSECONDS.toMillis(submitted - start));
        LOGGER.info("Total time: {} ms", TimeUnit.NANOSECONDS.toMillis(completed - start));
    }

    private static void runSyncWithKeys(OrderEventPublisher publisher) throws ExecutionException, InterruptedException, TimeoutException {
        for (String orderEvent : List.of("ORDER_CREATED", "ORDER_PAID", "ORDER_SHIPPED")) {
            for (String orderId : List.of("order-100", "order-101", "order-102")) {
                publisher.send(orderId, orderEvent);
            }
        }
    }

    private static void runAsyncWithFuture(OrderEventPublisher publisher) throws InterruptedException, ExecutionException {
        List<Future<RecordMetadata>> futureMetadata = new ArrayList<>();
        for (int i = 1; i <= 30; i++) {
            futureMetadata.add(publisher.sendAsync("message-" + i));
        }
        publisher.flush();
        for (Future<RecordMetadata> future : futureMetadata) {
            RecordMetadata metadata = future.get();
            LOGGER.info("key={} value={} partition={} offset={}", "empty", "-", metadata.partition(), metadata.offset());
        }
    }

    private static void runExplicitPartition(OrderEventPublisher publisher) throws ExecutionException, InterruptedException, TimeoutException {
//        publisher.send(0, "order-200", "ORDER_CREATED");
//        publisher.send(1, "order-200", "ORDER_PAID");
//        publisher.send(2, "order-200", "ORDER_SHIPPED");

        publisher.send(5, "order-201", "ORDER_CREATED");
    }

    private static void runSyncWithNoKeys(OrderEventPublisher publisher) throws ExecutionException, InterruptedException, TimeoutException {
        for (int i = 1; i <= 30; i++) {
            publisher.send("message-" + i);
        }
    }
}
