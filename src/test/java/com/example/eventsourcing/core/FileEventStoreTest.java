package com.example.eventsourcing.core;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class FileEventStoreTest {

    @TempDir
    Path dir;

    private static Event event(String id, long seq, EventType type) {
        String payload = type == EventType.ORDER_CREATED ? "sku=S,quantity=1" : "";
        return new Event(id, seq, type, payload, Instant.now());
    }

    @Test
    void appendsAreReadBackInOrderAndFilteredByAggregate() {
        FileEventStore store = new FileEventStore(dir.resolve("log"));
        store.append(event("a", 0, EventType.ORDER_CREATED));
        store.append(event("b", 0, EventType.ORDER_CREATED));
        store.append(event("a", 1, EventType.ORDER_PAID));

        assertEquals(3, store.readAll().size());
        assertEquals(List.of(0L, 1L), store.readStream("a").stream().map(Event::getSequenceNumber).toList());
        assertEquals(1, store.readStream("b").size());
        assertTrue(store.readStream("missing").isEmpty());
    }

    @Test
    void eventsSurviveReopeningTheStore() {
        Path log = dir.resolve("log");
        new FileEventStore(log).append(event("a", 0, EventType.ORDER_CREATED));

        assertEquals(1, new FileEventStore(log).readStream("a").size());
    }

    @Test
    void truncatedTrailingLineIsSkippedOnReplay() throws Exception {
        Path log = dir.resolve("log");
        FileEventStore store = new FileEventStore(log);
        store.append(event("a", 0, EventType.ORDER_CREATED));
        Files.write(log, "a|1|ORDER_PA".getBytes(StandardCharsets.UTF_8), StandardOpenOption.APPEND);

        assertEquals(1, store.readAll().size());
    }

    @Test
    void appendAfterACrashDoesNotGetGluedOntoTheTornLine() throws Exception {
        Path log = dir.resolve("log");
        new FileEventStore(log).append(event("a", 0, EventType.ORDER_CREATED));
        // Crash mid-write: partial line, no trailing newline.
        Files.write(log, "a|1|ORDER_PA".getBytes(StandardCharsets.UTF_8), StandardOpenOption.APPEND);

        // Restart: reopen the store and keep writing.
        FileEventStore reopened = new FileEventStore(log);
        reopened.append(event("a", 1, EventType.ORDER_PAID));

        List<Event> stream = reopened.readStream("a");
        assertEquals(List.of(EventType.ORDER_CREATED, EventType.ORDER_PAID), stream.stream().map(Event::getType).toList());
    }

    @Test
    void concurrentAppendsNeverInterleaveLines() throws Exception {
        FileEventStore store = new FileEventStore(dir.resolve("log"));
        int threads = 8, perThread = 50;
        Thread[] workers = new Thread[threads];
        for (int t = 0; t < threads; t++) {
            String id = "agg-" + t;
            workers[t] = new Thread(() -> {
                for (int i = 0; i < perThread; i++) store.append(event(id, i, EventType.ORDER_PAID));
            });
            workers[t].start();
        }
        for (Thread w : workers) w.join();

        assertEquals(threads * perThread, store.readAll().size(), "every line must parse cleanly");
    }
}
