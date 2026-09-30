package com.example.eventsourcing.kafka;

import com.example.eventsourcing.core.Event;
import com.example.eventsourcing.core.EventType;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Properties;
import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.*;

class KafkaEventPublisherTest {

    private static Event created(String id) {
        return new Event(id, 0, EventType.ORDER_CREATED, "sku=S,quantity=1", Instant.parse("2026-01-01T00:00:00Z"));
    }

    @Test
    void publishesSerializedEventKeyedByAggregateId() {
        MockProducer<String, String> producer = new MockProducer<>(true, new StringSerializer(), new StringSerializer());
        KafkaEventPublisher publisher = new KafkaEventPublisher(producer, "order-events");

        Event event = created("order-7");
        publisher.publish(event);

        assertEquals(1, producer.history().size());
        ProducerRecord<String, String> record = producer.history().get(0);
        assertEquals("order-events", record.topic());
        assertEquals("order-7", record.key(), "keying by aggregateId keeps one order's events on one partition, in order");
        assertEquals(event.serialize(), record.value());
    }

    @Test
    void publishBlocksUntilTheBrokerAcknowledges() throws Exception {
        MockProducer<String, String> producer = new MockProducer<>(false, new StringSerializer(), new StringSerializer());
        KafkaEventPublisher publisher = new KafkaEventPublisher(producer, "order-events");

        ExecutorService pool = Executors.newSingleThreadExecutor();
        Future<?> send = pool.submit(() -> publisher.publish(created("o1")));
        Thread.sleep(200);
        assertFalse(send.isDone(), "must not return before the send is acknowledged");

        assertTrue(producer.completeNext());
        send.get(5, TimeUnit.SECONDS);
        pool.shutdown();
    }

    @Test
    void brokerFailureSurfacesAsAnException() throws Exception {
        MockProducer<String, String> producer = new MockProducer<>(false, new StringSerializer(), new StringSerializer());
        KafkaEventPublisher publisher = new KafkaEventPublisher(producer, "order-events");

        ExecutorService pool = Executors.newSingleThreadExecutor();
        Future<?> send = pool.submit(() -> publisher.publish(created("o1")));
        while (producer.history().isEmpty()) Thread.sleep(10);
        producer.errorNext(new RuntimeException("leader not available"));

        ExecutionException thrown = assertThrows(ExecutionException.class, () -> send.get(5, TimeUnit.SECONDS));
        assertTrue(thrown.getCause().getMessage().startsWith("Failed to publish event"));
        pool.shutdown();
    }

    @Test
    void producerIsConfiguredForDurability() {
        Properties props = KafkaEventPublisher.producerProperties("localhost:9092");
        assertEquals("all", props.get(ProducerConfig.ACKS_CONFIG));
        assertEquals(true, props.get(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG));
    }
}
