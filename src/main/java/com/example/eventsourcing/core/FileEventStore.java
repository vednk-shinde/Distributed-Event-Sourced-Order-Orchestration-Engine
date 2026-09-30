package com.example.eventsourcing.core;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.*;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Collectors;

/**
 * Append-only, file-backed EventStore. Every append is forced to disk
 * (FileChannel.force) before append() returns, so a fully-acknowledged
 * write is never lost, even if the process or machine dies right after.
 *
 * A single {@link ReentrantLock} serializes writes across ALL aggregates,
 * not per-aggregate — this is deliberate: it is the log's write lock, not
 * the aggregate's business-logic lock (that's {@code CommandBus}'s job).
 * Conflating the two is a common event-sourcing bug: locking the log
 * doesn't stop two commands from racing on the same aggregate's *decision
 * logic*, it only stops corrupted interleaved writes to the file itself.
 */
public final class FileEventStore implements EventStore {
    private final Path logFile;
    private final ReentrantLock writeLock = new ReentrantLock();

    public FileEventStore(Path logFile) {
        this.logFile = logFile;
        try {
            if (!Files.exists(logFile)) {
                Files.createFile(logFile);
            }
            sealTornTail();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * A crash mid-write can leave the file ending in a partial line with no
     * newline. Without this, the next append would be concatenated onto that
     * fragment and the new, valid event would be unreadable too. Terminating
     * the fragment keeps the damage to the one torn line replay already skips.
     */
    private void sealTornTail() throws IOException {
        try (FileChannel channel = FileChannel.open(logFile, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
            long size = channel.size();
            if (size == 0) return;
            ByteBuffer last = ByteBuffer.allocate(1);
            channel.read(last, size - 1);
            if (last.get(0) != '\n') {
                channel.write(ByteBuffer.wrap(new byte[]{'\n'}), size);
                channel.force(false);
            }
        }
    }

    @Override
    public void append(Event event) {
        appendInternal(event);
    }

    private void appendInternal(Event event) {
        writeLock.lock();
        try (FileChannel channel = FileChannel.open(logFile, StandardOpenOption.WRITE, StandardOpenOption.APPEND)) {
            ByteBuffer line = ByteBuffer.wrap((event.serialize() + "\n").getBytes(StandardCharsets.UTF_8));
            while (line.hasRemaining()) {
                channel.write(line);
            }
            // Push the bytes past the OS page cache before append() returns,
            // so an acknowledged event survives a power loss, not just a process crash.
            channel.force(false);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to append event " + event, e);
        } finally {
            writeLock.unlock();
        }
    }

    @Override
    public List<Event> readStream(String aggregateId) {
        return readAll().stream()
                .filter(e -> e.getAggregateId().equals(aggregateId))
                .sorted(Comparator.comparingLong(Event::getSequenceNumber))
                .collect(Collectors.toList());
    }

    @Override
    public List<Event> readAll() {
        List<Event> events = new ArrayList<>();
        try (BufferedReader reader = Files.newBufferedReader(logFile, StandardCharsets.UTF_8)) {
            String line;
            int corrupt = 0;
            while ((line = reader.readLine()) != null) {
                Event event = Event.deserialize(line);
                if (event == null) {
                    corrupt++; // e.g. a truncated final line from a crash mid-write
                    continue;
                }
                events.add(event);
            }
            if (corrupt > 0) {
                System.err.println("[FileEventStore] skipped " + corrupt + " corrupt/truncated line(s) during replay");
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return events;
    }
}
