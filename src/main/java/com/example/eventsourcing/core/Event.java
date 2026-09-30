package com.example.eventsourcing.core;

import java.time.Instant;
import java.util.Objects;

/**
 * A single immutable fact appended to an aggregate's event stream.
 * Events are the ONLY source of truth in this system — the current state
 * of an order is never stored directly, only derived by replaying these.
 *
 * The payload is intentionally a simple pipe-delimited string rather than
 * JSON/Avro: this keeps the core dependency-free (compiles with the JDK
 * alone, no Jackson/Avro on the classpath) so it can be verified without
 * a build tool pulling from Maven Central. A production system should
 * replace {@link #serialize()} / {@link #deserialize(String)} with a
 * schema-registry-backed format (Avro/Protobuf) — see README.
 */
public final class Event {
    private final String aggregateId;
    private final long sequenceNumber; // position within this aggregate's stream — used to detect gaps/corruption on replay
    private final EventType type;
    private final String payload; // e.g. "sku=ABC,quantity=3"
    private final Instant occurredAt;

    public Event(String aggregateId, long sequenceNumber, EventType type, String payload, Instant occurredAt) {
        this.aggregateId = Objects.requireNonNull(aggregateId);
        this.sequenceNumber = sequenceNumber;
        this.type = Objects.requireNonNull(type);
        this.payload = payload == null ? "" : payload;
        this.occurredAt = Objects.requireNonNull(occurredAt);
    }

    public String getAggregateId() { return aggregateId; }
    public long getSequenceNumber() { return sequenceNumber; }
    public EventType getType() { return type; }
    public String getPayload() { return payload; }
    public Instant getOccurredAt() { return occurredAt; }

    /** Serializes to the on-disk line format: aggregateId|seq|type|occurredAt|payload */
    public String serialize() {
        return aggregateId + "|" + sequenceNumber + "|" + type + "|" + occurredAt + "|" + payload;
    }

    /**
     * Parses a serialized line back into an Event. Returns null (rather
     * than throwing) for a malformed/truncated line — this is the
     * exact case a crash mid-write produces (a partially flushed final
     * line), and the replay engine relies on this method never throwing
     * so one corrupt trailing line can't take down an entire replay.
     */
    public static Event deserialize(String line) {
        if (line == null || line.isBlank()) return null;
        String[] parts = line.split("\\|", 5);
        if (parts.length < 5) return null; // truncated write — not enough fields
        try {
            String aggId = parts[0];
            long seq = Long.parseLong(parts[1]);
            EventType type = EventType.valueOf(parts[2]);
            Instant occurredAt = Instant.parse(parts[3]);
            String payload = parts[4];
            return new Event(aggId, seq, type, payload, occurredAt);
        } catch (Exception malformed) {
            return null; // any parse failure = treat as corrupt, skip
        }
    }

    @Override
    public String toString() {
        return serialize();
    }
}
