package com.example.eventsourcing.core;

/**
 * Outbound port for committed events. The core only knows this interface;
 * {@code kafka.KafkaEventPublisher} is the production implementation, and
 * tests can plug in an in-memory one without a broker.
 */
public interface EventPublisher {
    /** Publishes an already-committed event. Should throw if delivery is not confirmed. */
    void publish(Event event);
}
