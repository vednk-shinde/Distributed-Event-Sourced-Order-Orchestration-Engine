package com.example.eventsourcing.core;

public sealed interface OrderCommand permits
        OrderCommand.CreateOrder, OrderCommand.PayOrder, OrderCommand.ShipOrder, OrderCommand.CancelOrder {

    String orderId();

    record CreateOrder(String orderId, String sku, int quantity) implements OrderCommand {}
    record PayOrder(String orderId) implements OrderCommand {}
    record ShipOrder(String orderId) implements OrderCommand {}
    record CancelOrder(String orderId) implements OrderCommand {}
}
