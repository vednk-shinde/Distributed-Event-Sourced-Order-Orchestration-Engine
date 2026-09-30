package com.example.eventsourcing.core;

import java.util.List;

/**
 * The append-only log every aggregate's history lives in. In production
 * this interface is backed by a Kafka topic partitioned by aggregateId
 * (see {@code kafka.KafkaEventPublisher}); here it's backed by
 * {@link FileEventStore} so the append/replay contract can be exercised
 * and verified without a running Kafka broker.
 */
public interface EventStore {
    /** Appends an event. Must be safe to call concurrently for different aggregateIds. */
    void append(Event event);

    /** Returns all events for one aggregate, in sequence order, skipping any corrupt entries. */
    List<Event> readStream(String aggregateId);

    /** Returns every event ever appended, in file order, skipping any corrupt entries — used for full-system replay after a crash. */
    List<Event> readAll();
}
