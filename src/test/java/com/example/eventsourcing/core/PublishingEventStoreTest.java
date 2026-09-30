package com.example.eventsourcing.core;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class PublishingEventStoreTest {

    @TempDir
    Path dir;

    @Test
    void publishesEachCommittedEventInOrder() {
        List<Event> published = new ArrayList<>();
        EventStore store = new PublishingEventStore(new FileEventStore(dir.resolve("log")), published::add);
        CommandBus bus = new CommandBus(store);

        bus.handle(new OrderCommand.CreateOrder("o1", "SKU", 1));
        bus.handle(new OrderCommand.PayOrder("o1"));

        assertEquals(List.of(EventType.ORDER_CREATED, EventType.ORDER_PAID), published.stream().map(Event::getType).toList());
    }

    @Test
    void rejectedCommandsPublishNothing() {
        List<Event> published = new ArrayList<>();
        CommandBus bus = new CommandBus(new PublishingEventStore(new FileEventStore(dir.resolve("log")), published::add));

        assertThrows(IllegalStateException.class, () -> bus.handle(new OrderCommand.ShipOrder("o1")));
        assertTrue(published.isEmpty());
    }

    @Test
    void eventIsCommittedLocallyBeforePublishIsAttempted() {
        FileEventStore local = new FileEventStore(dir.resolve("log"));
        EventStore store = new PublishingEventStore(local, event -> {
            throw new RuntimeException("broker down");
        });

        assertThrows(RuntimeException.class, () -> new CommandBus(store).handle(new OrderCommand.CreateOrder("o1", "SKU", 1)));
        assertEquals(1, local.readStream("o1").size(), "local log stays the source of truth; publish can be retried");
    }
}
