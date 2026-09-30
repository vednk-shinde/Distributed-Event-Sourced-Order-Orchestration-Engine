package com.example.eventsourcing.core;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

import static org.junit.jupiter.api.Assertions.*;

class ReplayEngineTest {

    @TempDir
    Path dir;

    @Test
    void rebuildsReadModelForEveryAggregate() {
        EventStore store = new FileEventStore(dir.resolve("log"));
        CommandBus bus = new CommandBus(store);
        bus.handle(new OrderCommand.CreateOrder("o1", "SKU-1", 2));
        bus.handle(new OrderCommand.PayOrder("o1"));
        bus.handle(new OrderCommand.CreateOrder("o2", "SKU-2", 5));
        bus.handle(new OrderCommand.CancelOrder("o2"));

        OrderQueryService view = new OrderQueryService();
        new ReplayEngine(store, view).replayAll();

        assertEquals(OrderAggregate.Status.PAID, view.findById("o1").orElseThrow().getStatus());
        assertEquals(OrderAggregate.Status.CANCELLED, view.findById("o2").orElseThrow().getStatus());
        assertEquals(2, view.snapshot().size());
    }

    @Test
    void replayIsIdempotent() {
        EventStore store = new FileEventStore(dir.resolve("log"));
        CommandBus bus = new CommandBus(store);
        bus.handle(new OrderCommand.CreateOrder("o1", "SKU-1", 2));
        bus.handle(new OrderCommand.PayOrder("o1"));

        OrderQueryService view = new OrderQueryService();
        ReplayEngine engine = new ReplayEngine(store, view);
        engine.replayAll();
        engine.replayAll();

        OrderAggregate order = view.findById("o1").orElseThrow();
        assertEquals(OrderAggregate.Status.PAID, order.getStatus());
        assertEquals(1, order.getLastSequenceNumber());
    }

    @Test
    void recoversLastCleanStateAfterCrashMidWrite() throws Exception {
        Path log = dir.resolve("log");
        EventStore store = new FileEventStore(log);
        CommandBus bus = new CommandBus(store);
        bus.handle(new OrderCommand.CreateOrder("o1", "SKU-9", 5));
        bus.handle(new OrderCommand.PayOrder("o1"));
        Files.write(log, "o1|2|ORDER_SHI".getBytes(StandardCharsets.UTF_8), StandardOpenOption.APPEND);

        OrderQueryService view = new OrderQueryService();
        new ReplayEngine(new FileEventStore(log), view).replayAll();

        OrderAggregate order = view.findById("o1").orElseThrow();
        assertEquals(OrderAggregate.Status.PAID, order.getStatus());
        assertEquals(5, order.getQuantity());
    }

    @Test
    void commandsCanContinueAfterCrashRecovery() throws Exception {
        Path log = dir.resolve("log");
        new CommandBus(new FileEventStore(log)).handle(new OrderCommand.CreateOrder("o1", "SKU-9", 5));
        Files.write(log, "o1|1|ORDER_PA".getBytes(StandardCharsets.UTF_8), StandardOpenOption.APPEND);

        EventStore restarted = new FileEventStore(log);
        CommandBus bus = new CommandBus(restarted);
        bus.handle(new OrderCommand.PayOrder("o1"));
        bus.handle(new OrderCommand.ShipOrder("o1"));

        OrderQueryService view = new OrderQueryService();
        new ReplayEngine(restarted, view).replayAll();
        assertEquals(OrderAggregate.Status.SHIPPED, view.findById("o1").orElseThrow().getStatus());
    }
}
