package com.example.eventsourcing.core;

import java.util.List;
import java.util.Objects;

/**
 * Decorates a local {@link EventStore} so every appended event is also
 * published downstream (e.g. to Kafka) once it is durably committed.
 *
 * Ordering matters: the event is written to the local log FIRST and only
 * then published. If publishing fails the command still fails loudly, but
 * the local log remains the source of truth and nothing downstream ever
 * sees an event that was not committed. Re-publishing is safe because
 * consumers de-duplicate by (aggregateId, sequenceNumber) in
 * {@link OrderAggregate#apply}.
 */
public final class PublishingEventStore implements EventStore {
    private final EventStore delegate;
    private final EventPublisher publisher;

    public PublishingEventStore(EventStore delegate, EventPublisher publisher) {
        this.delegate = Objects.requireNonNull(delegate);
        this.publisher = Objects.requireNonNull(publisher);
    }

    @Override
    public void append(Event event) {
        delegate.append(event);
        publisher.publish(event);
    }

    @Override
    public List<Event> readStream(String aggregateId) {
        return delegate.readStream(aggregateId);
    }

    @Override
    public List<Event> readAll() {
        return delegate.readAll();
    }
}
