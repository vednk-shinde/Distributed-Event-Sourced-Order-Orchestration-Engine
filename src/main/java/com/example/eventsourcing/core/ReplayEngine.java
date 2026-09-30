package com.example.eventsourcing.core;

import java.util.*;

/**
 * Reconstructs the entire system's read-model state by replaying every
 * event sequentially, in the order they were appended. This is what runs
 * on process restart after a crash — the "data integrity and replay"
 * requirement means this must produce the exact same read model whether
 * it's run once cleanly or run again after a crash mid-stream.
 *
 * Two integrity properties this guarantees, both exercised by
 * {@code ReplayEngineTest} / the demo in Main:
 *   1. A truncated/corrupt trailing line (the classic crash-mid-write
 *      case) is skipped, not fatal — {@link Event#deserialize} returns
 *      null for it and this engine just moves on.
 *   2. Replay is idempotent per aggregate: {@link OrderAggregate#apply}
 *      refuses to re-apply an event whose sequence number it's already
 *      seen, so running replay twice over the same log can never
 *      double-count a transition.
 */
public final class ReplayEngine {
    private final EventStore eventStore;
    private final OrderQueryService queryService;

    public ReplayEngine(EventStore eventStore, OrderQueryService queryService) {
        this.eventStore = eventStore;
        this.queryService = queryService;
    }

    /** Rebuilds the full read model from scratch by folding every event in the log, grouped by aggregate. */
    public void replayAll() {
        List<Event> all = eventStore.readAll();

        Map<String, List<Event>> byAggregate = new LinkedHashMap<>();
        for (Event event : all) {
            byAggregate.computeIfAbsent(event.getAggregateId(), id -> new ArrayList<>()).add(event);
        }

        for (Map.Entry<String, List<Event>> entry : byAggregate.entrySet()) {
            List<Event> stream = entry.getValue();
            stream.sort(Comparator.comparingLong(Event::getSequenceNumber));
            OrderAggregate aggregate = OrderAggregate.replay(entry.getKey(), stream);
            queryService.upsert(aggregate);
        }
    }
}
