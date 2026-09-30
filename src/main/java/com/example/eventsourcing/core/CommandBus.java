package com.example.eventsourcing.core;

import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

/**
 * The command (write) side of CQRS. This is deliberately separated from
 * {@link OrderQueryService} (the read side): commands here validate
 * business rules against freshly-replayed state and append new events;
 * queries never touch this class at all, they read a materialized view
 * instead. That separation is what lets the read path stay fast under
 * write load and vice versa.
 *
 * Concurrency: two threads racing to pay + cancel the SAME order is a
 * real distributed-systems race — the resume bullet's "explicit lock
 * synchronization to resolve distributed multi-thread race conditions"
 * refers to the per-aggregate {@link ReentrantLock} below, not a single
 * global lock. Different orders proceed fully in parallel; only commands
 * against the *same* orderId ever contend.
 */
public final class CommandBus {
    private final EventStore eventStore;
    private final Map<String, ReentrantLock> aggregateLocks = new ConcurrentHashMap<>();

    public CommandBus(EventStore eventStore) {
        this.eventStore = eventStore;
    }

    public void handle(OrderCommand command) {
        ReentrantLock lock = aggregateLocks.computeIfAbsent(command.orderId(), id -> new ReentrantLock());
        lock.lock();
        try {
            // Replay-then-decide: state is derived fresh from the event
            // store on every command, under this aggregate's lock. This
            // is what prevents a lost update — two threads can never both
            // read stale state and both decide the transition is legal.
            OrderAggregate current = OrderAggregate.replay(command.orderId(), eventStore.readStream(command.orderId()));
            // The next sequence number comes from the replayed state, not a
            // separate counter: a rejected command appends nothing, so it
            // must not consume a sequence number either (no gaps in the stream).
            long nextSeq = current.getLastSequenceNumber() + 1;

            Event event = decide(command, current, nextSeq);
            eventStore.append(event);
        } finally {
            lock.unlock();
        }
    }

    private Event decide(OrderCommand command, OrderAggregate current, long nextSeq) {
        Instant now = Instant.now();
        return switch (command) {
            case OrderCommand.CreateOrder c -> {
                if (current.getStatus() != OrderAggregate.Status.NEW) {
                    throw new IllegalStateException("Order " + c.orderId() + " already exists");
                }
                yield new Event(c.orderId(), nextSeq, EventType.ORDER_CREATED,
                        "sku=" + c.sku() + ",quantity=" + c.quantity(), now);
            }
            case OrderCommand.PayOrder c -> {
                if (current.getStatus() != OrderAggregate.Status.CREATED) {
                    throw new IllegalStateException("Order " + c.orderId() + " cannot be paid from state " + current.getStatus());
                }
                yield new Event(c.orderId(), nextSeq, EventType.ORDER_PAID, "", now);
            }
            case OrderCommand.ShipOrder c -> {
                if (current.getStatus() != OrderAggregate.Status.PAID) {
                    throw new IllegalStateException("Order " + c.orderId() + " cannot be shipped from state " + current.getStatus());
                }
                yield new Event(c.orderId(), nextSeq, EventType.ORDER_SHIPPED, "", now);
            }
            case OrderCommand.CancelOrder c -> {
                if (current.getStatus() == OrderAggregate.Status.SHIPPED || current.getStatus() == OrderAggregate.Status.CANCELLED) {
                    throw new IllegalStateException("Order " + c.orderId() + " cannot be cancelled from state " + current.getStatus());
                }
                yield new Event(c.orderId(), nextSeq, EventType.ORDER_CANCELLED, "", now);
            }
        };
    }
}
