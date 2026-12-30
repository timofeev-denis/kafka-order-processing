package ru.code4fun.study;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.concurrent.ExecutionException;

public class Main {

    private static final Logger LOGGER = LoggerFactory.getLogger(Main.class);

    static void main() throws ExecutionException, InterruptedException {
        try (var publisher = new OrderEventPublisher()) {
            for (String orderEvent : List.of("ORDER_CREATED", "ORDER_PAID", "ORDER_SHIPPED")) {
                for (String orderId : List.of("order-100", "order-101", "order-102")) {
                    publisher.send(orderId, orderEvent);
                }
            }
        }
    }
}
