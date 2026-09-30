package com.example.eventsourcing.kafka;

import com.example.eventsourcing.core.Event;
import com.example.eventsourcing.core.EventType;
import com.example.eventsourcing.core.OrderAggregate;
import com.example.eventsourcing.core.OrderQueryService;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class KafkaEventConsumerTest {

    private static final TopicPartition PARTITION = new TopicPartition("order-events", 0);

    private MockConsumer<String, String> mock;
    private OrderQueryService readModel;
    private KafkaEventConsumer consumer;
    private long offset;

    @BeforeEach
    void setUp() {
        mock = new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        mock.assign(List.of(PARTITION));
        mock.updateBeginningOffsets(Map.of(PARTITION, 0L));
        readModel = new OrderQueryService();
        consumer = new KafkaEventConsumer(mock, null, readModel);
    }

    private void deliver(String orderId, long seq, EventType type) {
        String payload = type == EventType.ORDER_CREATED ? "sku=SKU-1,quantity=2" : "";
        deliverRaw(orderId, new Event(orderId, seq, type, payload, Instant.now()).serialize());
    }

    private void deliverRaw(String key, String value) {
        mock.addRecord(new ConsumerRecord<>(PARTITION.topic(), PARTITION.partition(), offset++, key, value));
    }

    @Test
    void foldsEventsIntoTheReadModelAndCommitsOffsets() {
        deliver("o1", 0, EventType.ORDER_CREATED);
        deliver("o1", 1, EventType.ORDER_PAID);

        assertEquals(2, consumer.pollOnce(Duration.ZERO));

        OrderAggregate order = readModel.findById("o1").orElseThrow();
        assertEquals(OrderAggregate.Status.PAID, order.getStatus());
        assertEquals(2, order.getQuantity());
        assertEquals(2L, mock.committed(Set.of(PARTITION)).get(PARTITION).offset());
    }

    @Test
    void redeliveredEventsAreNotAppliedTwice() {
        deliver("o1", 0, EventType.ORDER_CREATED);
        deliver("o1", 1, EventType.ORDER_CANCELLED);
        consumer.pollOnce(Duration.ZERO);

        // At-least-once delivery: the same events arrive again after a rebalance.
        deliver("o1", 0, EventType.ORDER_CREATED);
        deliver("o1", 1, EventType.ORDER_CANCELLED);
        consumer.pollOnce(Duration.ZERO);

        OrderAggregate order = readModel.findById("o1").orElseThrow();
        assertEquals(OrderAggregate.Status.CANCELLED, order.getStatus());
        assertEquals(1, order.getLastSequenceNumber());
    }

    @Test
    void corruptMessagesAreSkippedWithoutStoppingTheLoop() {
        deliverRaw("o1", "garbage");
        deliver("o1", 0, EventType.ORDER_CREATED);

        assertEquals(1, consumer.pollOnce(Duration.ZERO));
        assertEquals(OrderAggregate.Status.CREATED, readModel.findById("o1").orElseThrow().getStatus());
    }

    @Test
    void stopFromAnotherThreadEndsRunAndClosesTheConsumer() throws Exception {
        Thread loop = new Thread(consumer);
        loop.start();
        deliver("o1", 0, EventType.ORDER_CREATED);

        long deadline = System.currentTimeMillis() + 5_000;
        while (readModel.findById("o1").isEmpty() && System.currentTimeMillis() < deadline) Thread.sleep(10);
        assertTrue(readModel.findById("o1").isPresent());

        consumer.stop();
        loop.join(5_000);

        assertFalse(loop.isAlive());
        assertTrue(mock.closed());
    }

    @Test
    void consumerUsesManualCommits() {
        Properties props = KafkaEventConsumer.consumerProperties("localhost:9092", "g");
        assertEquals(false, props.get(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG));
    }
}
