package com.example.eventsourcing.core;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The query (read) side of CQRS: a materialized view of every order,
 * kept in memory for fast reads. It is populated ONLY by
 * {@link ReplayEngine}, never by {@link CommandBus} directly — commands
 * append events, the replay engine folds events into this view. That
 * indirection is the actual point of CQRS: the write model (event log)
 * and the read model (this map) can evolve, scale, and be rebuilt
 * completely independently of each other.
 */
public final class OrderQueryService {
    private final Map<String, OrderAggregate> readModel = new ConcurrentHashMap<>();

    public void upsert(OrderAggregate aggregate) {
        readModel.put(aggregate.getOrderId(), aggregate);
    }

    public Optional<OrderAggregate> findById(String orderId) {
        return Optional.ofNullable(readModel.get(orderId));
    }

    public Map<String, OrderAggregate> snapshot() {
        return Map.copyOf(readModel);
    }
}
