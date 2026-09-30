package com.example.eventsourcing.kafka;

import com.example.eventsourcing.core.Event;
import com.example.eventsourcing.core.OrderAggregate;
import com.example.eventsourcing.core.OrderQueryService;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Consumes the order event topic and incrementally folds each event into
 * the read model — the streaming equivalent of {@code ReplayEngine},
 * except this runs continuously instead of once at startup. On process
 * restart, this consumer resumes from its committed offset and the
 * per-aggregate sequence-number guard in {@link OrderAggregate#apply}
 * ensures re-delivered (at-least-once) messages are never double-applied.
 *
 * Threading: KafkaConsumer is NOT thread-safe. {@link #run()} owns the
 * consumer on one thread; {@link #stop()} may be called from any other
 * thread and only calls {@code wakeup()}, the one thread-safe method. The
 * poll loop then exits and closes the consumer on its own thread.
 */
public final class KafkaEventConsumer implements Runnable {
    private final Consumer<String, String> consumer;
    private final OrderQueryService queryService;
    // Keeps each aggregate's in-memory state across polls so events can be
    // folded incrementally rather than re-reading the whole topic per message.
    private final ConcurrentMap<String, OrderAggregate> liveAggregates = new ConcurrentHashMap<>();
    private volatile boolean running = true;

    public KafkaEventConsumer(String bootstrapServers, String groupId, String topic, OrderQueryService queryService) {
        this(new KafkaConsumer<>(consumerProperties(bootstrapServers, groupId)), topic, queryService);
    }

    /** Lets tests (or custom wiring) supply the consumer, e.g. a MockConsumer. */
    public KafkaEventConsumer(Consumer<String, String> consumer, String topic, OrderQueryService queryService) {
        this.consumer = consumer;
        this.queryService = queryService;
        if (topic != null) {
            consumer.subscribe(List.of(topic));
        }
    }

    static Properties consumerProperties(String bootstrapServers, String groupId) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        // Manual offset commits: we only commit AFTER the event is safely
        // folded into the read model, so a crash between "consumed" and
        // "applied" just means the event is redelivered — safe, given
        // the idempotent apply() guard above.
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        return props;
    }

    @Override
    public void run() {
        try {
            while (running) {
                pollOnce(Duration.ofMillis(500));
            }
        } catch (WakeupException e) {
            if (running) throw e; // unexpected wakeup, not a shutdown request
        } finally {
            consumer.close();
        }
    }

    /** One poll/apply/commit cycle. Returns the number of events folded into the read model. */
    int pollOnce(Duration timeout) {
        ConsumerRecords<String, String> records = consumer.poll(timeout);
        int applied = 0;
        for (ConsumerRecord<String, String> record : records) {
            Event event = Event.deserialize(record.value());
            if (event == null) continue; // corrupt/unexpected message — skip, don't crash the consumer loop

            OrderAggregate aggregate = liveAggregates.computeIfAbsent(
                    event.getAggregateId(), OrderAggregate::new);
            aggregate.apply(event);
            queryService.upsert(aggregate);
            applied++;
        }
        if (!records.isEmpty()) {
            consumer.commitSync();
        }
        return applied;
    }

    /** Thread-safe shutdown request; the poll loop closes the consumer itself. */
    public void stop() {
        running = false;
        consumer.wakeup();
    }
}
