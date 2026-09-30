package com.example.eventsourcing.kafka;

import com.example.eventsourcing.core.Event;
import com.example.eventsourcing.core.EventPublisher;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;
import java.util.concurrent.ExecutionException;

/**
 * Production event publisher: appends events onto a Kafka topic keyed by
 * aggregateId, so Kafka's own partition ordering guarantee gives us "all
 * events for one order arrive in order" for free — the same guarantee
 * {@code FileEventStore} gives by reading one file sequentially.
 *
 * Plugged into the write path via {@code PublishingEventStore}; covered by
 * {@code KafkaEventPublisherTest} using kafka-clients' MockProducer.
 */
public final class KafkaEventPublisher implements EventPublisher, AutoCloseable {
    private final Producer<String, String> producer;
    private final String topic;

    public KafkaEventPublisher(String bootstrapServers, String topic) {
        this(new KafkaProducer<>(producerProperties(bootstrapServers)), topic);
    }

    /** Lets tests (or custom wiring) supply the producer, e.g. a MockProducer. */
    public KafkaEventPublisher(Producer<String, String> producer, String topic) {
        this.producer = producer;
        this.topic = topic;
    }

    static Properties producerProperties(String bootstrapServers) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        // Durability over raw throughput: acks=all + idempotence means a
        // published event is never silently lost even if a broker leader
        // fails right after this call — appropriate for financial/order
        // events where "acknowledged but actually lost" is the worst
        // possible failure mode.
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        return props;
    }

    @Override
    public void publish(Event event) {
        ProducerRecord<String, String> record =
                new ProducerRecord<>(topic, event.getAggregateId(), event.serialize());
        try {
            // Synchronous send: for the write path of a CQRS command, we
            // want to know the event actually landed before telling the
            // caller their command succeeded.
            producer.send(record).get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted publishing event " + event, e);
        } catch (ExecutionException e) {
            throw new RuntimeException("Failed to publish event " + event, e.getCause());
        }
    }

    @Override
    public void close() {
        producer.close();
    }
}
