package com.example.eventsourcing.core;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class CommandBusTest {

    @TempDir
    Path dir;

    private EventStore store;
    private CommandBus bus;

    @BeforeEach
    void setUp() {
        store = new FileEventStore(dir.resolve("events.log"));
        bus = new CommandBus(store);
    }

    private OrderAggregate state(String orderId) {
        return OrderAggregate.replay(orderId, store.readStream(orderId));
    }

    @Test
    void happyPathCreatesPaysAndShips() {
        bus.handle(new OrderCommand.CreateOrder("o1", "SKU-1", 2));
        bus.handle(new OrderCommand.PayOrder("o1"));
        bus.handle(new OrderCommand.ShipOrder("o1"));

        List<Event> stream = store.readStream("o1");
        assertEquals(List.of(EventType.ORDER_CREATED, EventType.ORDER_PAID, EventType.ORDER_SHIPPED),
                stream.stream().map(Event::getType).toList());
        assertEquals(OrderAggregate.Status.SHIPPED, state("o1").getStatus());
    }

    @Test
    void illegalTransitionsAreRejectedAndAppendNothing() {
        assertThrows(IllegalStateException.class, () -> bus.handle(new OrderCommand.PayOrder("o1")), "pay before create");

        bus.handle(new OrderCommand.CreateOrder("o1", "SKU-1", 1));
        assertThrows(IllegalStateException.class, () -> bus.handle(new OrderCommand.CreateOrder("o1", "SKU-1", 1)));
        assertThrows(IllegalStateException.class, () -> bus.handle(new OrderCommand.ShipOrder("o1")), "ship before pay");

        bus.handle(new OrderCommand.CancelOrder("o1"));
        assertThrows(IllegalStateException.class, () -> bus.handle(new OrderCommand.CancelOrder("o1")));
        assertThrows(IllegalStateException.class, () -> bus.handle(new OrderCommand.PayOrder("o1")));

        assertEquals(2, store.readStream("o1").size());
    }

    @Test
    void shippedOrdersCannotBeCancelled() {
        bus.handle(new OrderCommand.CreateOrder("o1", "SKU-1", 1));
        bus.handle(new OrderCommand.PayOrder("o1"));
        bus.handle(new OrderCommand.ShipOrder("o1"));
        assertThrows(IllegalStateException.class, () -> bus.handle(new OrderCommand.CancelOrder("o1")));
    }

    @Test
    void rejectedCommandsDoNotLeaveGapsInSequenceNumbers() {
        bus.handle(new OrderCommand.CreateOrder("o1", "SKU-1", 1));
        for (int i = 0; i < 5; i++) {
            assertThrows(IllegalStateException.class, () -> bus.handle(new OrderCommand.ShipOrder("o1")));
        }
        bus.handle(new OrderCommand.PayOrder("o1"));

        assertEquals(List.of(0L, 1L), store.readStream("o1").stream().map(Event::getSequenceNumber).toList());
    }

    @Test
    void separateCommandBusInstancesContinueTheSameStream() {
        bus.handle(new OrderCommand.CreateOrder("o1", "SKU-1", 1));
        new CommandBus(store).handle(new OrderCommand.PayOrder("o1"));

        assertEquals(List.of(0L, 1L), store.readStream("o1").stream().map(Event::getSequenceNumber).toList());
        assertEquals(OrderAggregate.Status.PAID, state("o1").getStatus());
    }

    @RepeatedTest(5)
    void racingCreatesOnTheSameOrderCommitExactlyOnce() throws Exception {
        int attempts = 20;
        ExecutorService pool = Executors.newFixedThreadPool(attempts);
        CountDownLatch ready = new CountDownLatch(attempts);
        CountDownLatch go = new CountDownLatch(1);
        AtomicInteger succeeded = new AtomicInteger();
        AtomicInteger rejected = new AtomicInteger();

        for (int i = 0; i < attempts; i++) {
            pool.submit(() -> {
                ready.countDown();
                go.await();
                try {
                    bus.handle(new OrderCommand.CreateOrder("race", "SKU", 1));
                    succeeded.incrementAndGet();
                } catch (IllegalStateException expected) {
                    rejected.incrementAndGet();
                }
                return null;
            });
        }
        ready.await();
        go.countDown();
        pool.shutdown();
        assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));

        assertEquals(1, succeeded.get());
        assertEquals(attempts - 1, rejected.get());
        assertEquals(1, store.readStream("race").size());
    }

    @Test
    void payAndCancelRaceNeverProducesBothOutcomes() throws Exception {
        for (int round = 0; round < 25; round++) {
            String id = "pc-" + round;
            bus.handle(new OrderCommand.CreateOrder(id, "SKU", 1));

            CountDownLatch go = new CountDownLatch(1);
            ExecutorService pool = Executors.newFixedThreadPool(2);
            Future<?> pay = pool.submit(() -> { go.await(); try { bus.handle(new OrderCommand.PayOrder(id)); } catch (IllegalStateException ignored) { } return null; });
            Future<?> cancel = pool.submit(() -> { go.await(); try { bus.handle(new OrderCommand.CancelOrder(id)); } catch (IllegalStateException ignored) { } return null; });
            go.countDown();
            pay.get(5, TimeUnit.SECONDS);
            cancel.get(5, TimeUnit.SECONDS);
            pool.shutdown();

            List<EventType> types = store.readStream(id).stream().map(Event::getType).toList();
            // Either cancel wins outright, or pay wins and cancel then legally cancels a PAID order.
            // What must never happen is a duplicate sequence number or a transition out of CANCELLED.
            assertTrue(types.equals(List.of(EventType.ORDER_CREATED, EventType.ORDER_CANCELLED))
                            || types.equals(List.of(EventType.ORDER_CREATED, EventType.ORDER_PAID, EventType.ORDER_CANCELLED)),
                    "unexpected stream " + types);
            assertEquals(types.size(), store.readStream(id).stream().map(Event::getSequenceNumber).distinct().count());
        }
    }

    @Test
    void differentOrdersProgressIndependentlyUnderConcurrency() throws Exception {
        int orders = 50;
        ExecutorService pool = Executors.newFixedThreadPool(8);
        List<Future<?>> futures = new java.util.ArrayList<>();
        for (int i = 0; i < orders; i++) {
            String id = "bulk-" + i;
            futures.add(pool.submit(() -> {
                bus.handle(new OrderCommand.CreateOrder(id, "SKU", 1));
                bus.handle(new OrderCommand.PayOrder(id));
                bus.handle(new OrderCommand.ShipOrder(id));
                return null;
            }));
        }
        for (Future<?> f : futures) f.get(30, TimeUnit.SECONDS);
        pool.shutdown();

        for (int i = 0; i < orders; i++) {
            assertEquals(OrderAggregate.Status.SHIPPED, state("bulk-" + i).getStatus());
        }
        assertEquals(orders * 3, store.readAll().size());
    }
}
