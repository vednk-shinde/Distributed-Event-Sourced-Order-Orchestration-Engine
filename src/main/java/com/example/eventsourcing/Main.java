package com.example.eventsourcing;

import com.example.eventsourcing.core.*;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Runnable, dependency-free demo proving three things end-to-end:
 *   1. CQRS: commands append events; a separate query service only ever
 *      sees state via ReplayEngine, never directly from CommandBus.
 *   2. Concurrency safety: many threads racing commands against the SAME
 *      order never produce an illegal state transition or a lost update.
 *   3. Crash-safe replay: a log file with a truncated trailing line
 *      (simulating a crash mid-write) still replays correctly, skipping
 *      only the corrupt line.
 */
public final class Main {
    public static void main(String[] args) throws Exception {
        Path logFile = Files.createTempFile("event-log", ".log");
        System.out.println("Event log: " + logFile);

        EventStore eventStore = new FileEventStore(logFile);
        CommandBus commandBus = new CommandBus(eventStore);
        OrderQueryService queryService = new OrderQueryService();
        ReplayEngine replayEngine = new ReplayEngine(eventStore, queryService);

        System.out.println("\n=== 1. Basic CQRS flow ===");
        commandBus.handle(new OrderCommand.CreateOrder("order-1", "SKU-100", 2));
        commandBus.handle(new OrderCommand.PayOrder("order-1"));
        commandBus.handle(new OrderCommand.ShipOrder("order-1"));
        replayEngine.replayAll();
        System.out.println("Read model for order-1: " + queryService.findById("order-1").orElseThrow());

        System.out.println("\n=== 2. Concurrency: racing commands against the SAME order ===");
        raceConditionDemo(eventStore);

        System.out.println("\n=== 3. Crash-safe replay: truncated trailing line ===");
        crashReplayDemo();

        eventStore = null; // let file handles go out of scope before temp cleanup
        System.out.println("\nAll demos completed.");
    }

    /**
     * Fires 20 concurrent CreateOrder attempts for the SAME orderId. Event
     * sourcing + the per-aggregate lock in CommandBus must ensure exactly
     * ONE of them wins and the other 19 are rejected as "already exists" —
     * never silently duplicated, and never a torn/partial write.
     */
    private static void raceConditionDemo(EventStore eventStore) throws InterruptedException {
        CommandBus commandBus = new CommandBus(eventStore);
        int attempts = 20;
        ExecutorService pool = Executors.newFixedThreadPool(attempts); // must be >= attempts: every
        // task blocks on `go` after counting down `ready`, so a smaller pool
        // deadlocks — the first batch would block forever waiting for `go`
        // while later tasks never get a thread to even reach `ready.countDown()`.
        CountDownLatch ready = new CountDownLatch(attempts);
        CountDownLatch go = new CountDownLatch(1);
        AtomicInteger succeeded = new AtomicInteger();
        AtomicInteger rejected = new AtomicInteger();

        for (int i = 0; i < attempts; i++) {
            pool.submit(() -> {
                ready.countDown();
                try {
                    go.await();
                    commandBus.handle(new OrderCommand.CreateOrder("order-race", "SKU-RACE", 1));
                    succeeded.incrementAndGet();
                } catch (IllegalStateException expected) {
                    rejected.incrementAndGet();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
        }
        ready.await();
        go.countDown(); // release all 20 threads at once — maximum contention on the same lock
        pool.shutdown();
        pool.awaitTermination(10, TimeUnit.SECONDS);

        System.out.printf("  %d attempts -> %d succeeded, %d rejected (expected: 1 succeeded, %d rejected)%n",
                attempts, succeeded.get(), rejected.get(), attempts - 1);

        List<Event> stream = eventStore.readStream("order-race");
        System.out.println("  Events actually persisted for order-race: " + stream.size() + " (expected: 1)");
        if (succeeded.get() != 1 || stream.size() != 1) {
            throw new AssertionError("Race condition NOT handled correctly — this would be a real bug");
        }
        System.out.println("  Race handled correctly: exactly one CreateOrder committed under 20-way contention.");
    }

    /** Simulates a crash by writing a well-formed log, then appending a truncated line directly to disk. */
    private static void crashReplayDemo() throws IOException {
        Path crashLog = Files.createTempFile("crash-log", ".log");
        EventStore store = new FileEventStore(crashLog);
        CommandBus bus = new CommandBus(store);

        bus.handle(new OrderCommand.CreateOrder("order-crash", "SKU-9", 5));
        bus.handle(new OrderCommand.PayOrder("order-crash"));

        // Simulate the process dying mid-write on a THIRD event: append a
        // deliberately truncated line, as if fsync only got half the bytes out.
        try (var os = Files.newOutputStream(crashLog, StandardOpenOption.APPEND)) {
            os.write("order-crash|2|ORDER_SHI".getBytes(StandardCharsets.UTF_8)); // no newline, no closing fields
        }

        System.out.println("  Simulated crash: appended a truncated trailing line to " + crashLog);

        OrderQueryService recoveredView = new OrderQueryService();
        ReplayEngine recovery = new ReplayEngine(store, recoveredView);
        recovery.replayAll(); // should print a warning about 1 skipped corrupt line and still succeed

        OrderAggregate recovered = recoveredView.findById("order-crash").orElseThrow();
        System.out.println("  Recovered state after crash: " + recovered);
        if (recovered.getStatus() != OrderAggregate.Status.PAID) {
            throw new AssertionError("Replay did not recover correctly from the truncated line");
        }
        System.out.println("  Replay correctly recovered state as of the last CLEAN event (PAID), ignoring the truncated one.");
    }
}
