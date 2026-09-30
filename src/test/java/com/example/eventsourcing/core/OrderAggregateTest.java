package com.example.eventsourcing.core;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class OrderAggregateTest {

    private static Event event(long seq, EventType type, String payload) {
        return new Event("order-1", seq, type, payload, Instant.now());
    }

    @Test
    void replayFoldsEventsIntoCurrentState() {
        OrderAggregate order = OrderAggregate.replay("order-1", List.of(
                event(0, EventType.ORDER_CREATED, "sku=SKU-1,quantity=4"),
                event(1, EventType.ORDER_PAID, ""),
                event(2, EventType.ORDER_SHIPPED, "")));

        assertEquals(OrderAggregate.Status.SHIPPED, order.getStatus());
        assertEquals("SKU-1", order.getSku());
        assertEquals(4, order.getQuantity());
        assertEquals(2, order.getLastSequenceNumber());
    }

    @Test
    void emptyStreamIsANewOrder() {
        OrderAggregate order = OrderAggregate.replay("order-1", List.of());
        assertEquals(OrderAggregate.Status.NEW, order.getStatus());
        assertEquals(-1, order.getLastSequenceNumber());
    }

    @Test
    void reappliedOrStaleEventsAreIgnored() {
        OrderAggregate order = new OrderAggregate("order-1");
        order.apply(event(0, EventType.ORDER_CREATED, "sku=SKU-1,quantity=1"));
        order.apply(event(1, EventType.ORDER_CANCELLED, ""));

        // At-least-once redelivery of an earlier event must not roll state back.
        order.apply(event(0, EventType.ORDER_CREATED, "sku=OTHER,quantity=9"));
        order.apply(event(1, EventType.ORDER_CANCELLED, ""));

        assertEquals(OrderAggregate.Status.CANCELLED, order.getStatus());
        assertEquals("SKU-1", order.getSku());
        assertEquals(1, order.getLastSequenceNumber());
    }
}
