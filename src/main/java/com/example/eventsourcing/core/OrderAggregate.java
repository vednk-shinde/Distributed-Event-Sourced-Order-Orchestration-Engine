package com.example.eventsourcing.core;

import java.util.List;

/**
 * The order's current state is never stored directly — it only ever
 * exists as the result of folding its event stream left-to-right. This
 * class IS that fold function plus the state it produces.
 */
public final class OrderAggregate {
    public enum Status { NEW, CREATED, PAID, SHIPPED, CANCELLED }

    private final String orderId;
    private Status status = Status.NEW;
    private String sku;
    private int quantity;
    private long lastSequenceNumber = -1;

    public OrderAggregate(String orderId) {
        this.orderId = orderId;
    }

    /** Rebuilds this aggregate's state by replaying its full event stream in order. */
    public static OrderAggregate replay(String orderId, List<Event> stream) {
        OrderAggregate aggregate = new OrderAggregate(orderId);
        for (Event event : stream) {
            aggregate.apply(event);
        }
        return aggregate;
    }

    /** Folds one more event into the current state. Public so live appends and replay share one code path. */
    public void apply(Event event) {
        if (event.getSequenceNumber() <= lastSequenceNumber) {
            // Already-applied or out-of-order event — replaying an
            // idempotent stream must never double-apply. This is the
            // guard that makes replay safe to re-run.
            return;
        }
        switch (event.getType()) {
            case ORDER_CREATED -> {
                String[] parts = event.getPayload().split(",");
                this.sku = extract(parts, "sku");
                this.quantity = Integer.parseInt(extract(parts, "quantity"));
                this.status = Status.CREATED;
            }
            case ORDER_PAID -> this.status = Status.PAID;
            case ORDER_SHIPPED -> this.status = Status.SHIPPED;
            case ORDER_CANCELLED -> this.status = Status.CANCELLED;
        }
        this.lastSequenceNumber = event.getSequenceNumber();
    }

    private static String extract(String[] kvPairs, String key) {
        for (String kv : kvPairs) {
            String[] p = kv.split("=", 2);
            if (p.length == 2 && p[0].equals(key)) return p[1];
        }
        throw new IllegalArgumentException("missing field: " + key);
    }

    public String getOrderId() { return orderId; }
    public Status getStatus() { return status; }
    public String getSku() { return sku; }
    public int getQuantity() { return quantity; }
    public long getLastSequenceNumber() { return lastSequenceNumber; }

    @Override
    public String toString() {
        return "Order{" + orderId + ", status=" + status + ", sku=" + sku + ", qty=" + quantity + "}";
    }
}
