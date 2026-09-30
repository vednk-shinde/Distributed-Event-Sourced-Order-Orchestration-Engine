package com.example.eventsourcing.kafka;

import com.example.eventsourcing.core.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

/**
 * End-to-end run against a real Kafka broker (see docker-compose.yml):
 * commands go through CommandBus -> local log -> Kafka topic, and a
 * separate consumer thread builds the read model purely from the topic.
 *
 * <pre>
 *   docker compose up -d kafka
 *   mvn -q package -DskipTests
 *   java -cp target/event-sourcing-engine.jar com.example.eventsourcing.kafka.KafkaDemo
 * </pre>
 */
public final class KafkaDemo {
    public static void main(String[] args) throws Exception {
        String bootstrap = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
        String topic = System.getenv().getOrDefault("ORDER_EVENTS_TOPIC", "order-events");
        String orderId = "order-" + UUID.randomUUID().toString().substring(0, 8);

        Path logFile = Files.createTempFile("kafka-demo", ".log");
        OrderQueryService readModel = new OrderQueryService();

        try (KafkaEventPublisher publisher = new KafkaEventPublisher(bootstrap, topic)) {
            KafkaEventConsumer consumer = new KafkaEventConsumer(bootstrap, "order-read-model-" + UUID.randomUUID(), topic, readModel);
            Thread consumerThread = new Thread(consumer, "order-event-consumer");
            consumerThread.start();

            EventStore store = new PublishingEventStore(new FileEventStore(logFile), publisher);
            CommandBus commandBus = new CommandBus(store);

            System.out.println("Publishing commands for " + orderId + " to " + bootstrap + " topic=" + topic);
            commandBus.handle(new OrderCommand.CreateOrder(orderId, "SKU-KAFKA", 3));
            commandBus.handle(new OrderCommand.PayOrder(orderId));
            commandBus.handle(new OrderCommand.ShipOrder(orderId));

            Instant deadline = Instant.now().plus(Duration.ofSeconds(30));
            while (Instant.now().isBefore(deadline)) {
                var order = readModel.findById(orderId);
                if (order.isPresent() && order.get().getStatus() == OrderAggregate.Status.SHIPPED) {
                    System.out.println("Read model built from Kafka: " + order.get());
                    break;
                }
                Thread.sleep(200);
            }

            consumer.stop();
            consumerThread.join(10_000);

            if (readModel.findById(orderId).map(OrderAggregate::getStatus).orElse(null) != OrderAggregate.Status.SHIPPED) {
                throw new IllegalStateException("Consumer did not observe SHIPPED for " + orderId + " within 30s");
            }
        } finally {
            Files.deleteIfExists(logFile);
        }
    }
}
