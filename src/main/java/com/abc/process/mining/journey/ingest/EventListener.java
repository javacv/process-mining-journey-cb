package com.abc.process.mining.journey.ingest;

import com.abc.process.mining.journey.core.StitchService;
import com.abc.process.mining.journey.model.EventPayload;
import com.abc.process.mining.journey.util.Constants;
import com.couchbase.client.java.Collection;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.Map;

import static com.abc.process.mining.journey.util.Constants.*;

/**
 * Kafka consumer listener that ingests incoming event messages
 * and forwards them to the {@link StitchService} for processing.
 * <p>
 * Responsibilities:
 * <ul>
 *   <li>Consumes raw JSON events from Kafka.</li>
 *   <li>Maps the payload into {@link EventPayload} objects.</li>
 *   <li>Delegates processing to the {@link StitchService}.</li>
 *   <li>Acknowledges messages on success.</li>
 * </ul>
 */
@Component
public class EventListener {

    private final StitchService stitch;
    private final ObjectMapper om = new ObjectMapper();

    /**
     * Creates a new {@code EventListener}.
     *
     * @param ckmaps      Couchbase collection for correlation key mappings
     *                    ({@link Constants#CKMAPS_COLLECTION}).
     * @param journeys    Couchbase collection for stitched journeys
     *                    ({@link Constants#JOURNEYS_COLLECTION}).
     * @param ttl         Lock TTL in milliseconds
     *                    ({@link Constants#LOCK_TTL}).
     * @param backoffMin  Minimum retry backoff in milliseconds
     *                    ({@link Constants#LOCK_BACKOFF_MIN}).
     * @param backoffMax  Maximum retry backoff in milliseconds
     *                    ({@link Constants#LOCK_BACKOFF_MAX}).
     * @param retryMax    Maximum number of retries
     *                    ({@link Constants#LOCK_RETRY_MAX}).
     */
    public EventListener(@Qualifier(CKMAPS_COLLECTION) Collection ckmaps,
                         @Qualifier(JOURNEYS_COLLECTION) Collection journeys,
                         @Value("${" + LOCK_TTL + "}") long ttl,
                         @Value("${" + LOCK_BACKOFF_MIN + "}") long backoffMin,
                         @Value("${" + LOCK_BACKOFF_MAX + "}") long backoffMax,
                         @Value("${" + LOCK_RETRY_MAX + "}") int retryMax) {
        this.stitch = new StitchService(ckmaps, journeys, ttl, backoffMin, backoffMax, retryMax);
    }

    /**
     * Kafka listener method triggered when an event is consumed.
     * <p>
     * Steps:
     * <ol>
     *   <li>Parses the JSON payload from Kafka into a {@code Map}.</li>
     *   <li>Builds an {@link EventPayload} object.</li>
     *   <li>Processes the payload via {@link StitchService#process(EventPayload, String)}.</li>
     *   <li>Acknowledges the message offset.</li>
     * </ol>
     *
     * @param rec the Kafka consumer record containing the raw JSON event.
     * @param ack acknowledgment handle for committing the offset.
     * @throws RuntimeException if parsing or processing fails.
     */
    @KafkaListener(
            topics = "#{@environment.getProperty('" + KAFKA_TOPIC_PROPERTY + "')}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void onMessage(ConsumerRecord<String, String> rec, Acknowledgment ack) {
        try {
            Map<?, ?> m = om.readValue(rec.value(), Map.class);
            Object date = m.get(EVENT_TIMESTAMP) == null ? m.get("timestamp") : m.get(EVENT_TIMESTAMP);

            var e = new EventPayload(
                    (String) m.get("eventId"),
                    (String) m.get("activity"),
                    (java.util.List<String>) m.get("correlationKeys"),
                    Instant.now() // fallback if timestamp missing
            );
            String owner = "c" + rec.partition();
            stitch.process(e, owner);
            ack.acknowledge();

        } catch (Exception ex) {
            throw new RuntimeException(ex);
        }
    }
}
