package com.example.eventsourcing.core;

import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;

class EventTest {

    @Test
    void serializeThenDeserializeRoundTrips() {
        Event original = new Event("order-1", 3, EventType.ORDER_CREATED, "sku=A|B,quantity=2",
                Instant.parse("2026-01-01T10:15:30Z"));

        Event parsed = Event.deserialize(original.serialize());

        assertNotNull(parsed);
        assertEquals("order-1", parsed.getAggregateId());
        assertEquals(3, parsed.getSequenceNumber());
        assertEquals(EventType.ORDER_CREATED, parsed.getType());
        assertEquals("sku=A|B,quantity=2", parsed.getPayload(), "payload is the last field, so it may contain '|'");
        assertEquals(original.getOccurredAt(), parsed.getOccurredAt());
    }

    @Test
    void malformedLinesDeserializeToNullInsteadOfThrowing() {
        assertNull(Event.deserialize(null));
        assertNull(Event.deserialize("   "));
        assertNull(Event.deserialize("order-1|2|ORDER_SHI"), "truncated write");
        assertNull(Event.deserialize("order-1|not-a-number|ORDER_PAID|2026-01-01T00:00:00Z|"));
        assertNull(Event.deserialize("order-1|1|NOT_A_TYPE|2026-01-01T00:00:00Z|"));
        assertNull(Event.deserialize("order-1|1|ORDER_PAID|not-a-timestamp|"));
    }
}
