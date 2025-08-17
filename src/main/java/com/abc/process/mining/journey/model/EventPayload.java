package com.abc.process.mining.journey.model;

import java.time.Instant;
import java.util.List;

/**
 * Immutable representation of an event consumed from a Kafka topic
 * and processed as part of a journey.
 * <p>
 * This record captures the essential attributes needed for
 * stitching and analysis:
 * <ul>
 *   <li>{@link #eventId} – unique identifier of the event.</li>
 *   <li>{@link #activity} – the business activity name (e.g., "Credit Check").</li>
 *   <li>{@link #correlationKeys} – list of correlation keys used to link
 *       this event to a journey.</li>
 *   <li>{@link #timestamp} – the logical or ingestion timestamp of the event.</li>
 * </ul>
 *
 * @param eventId         unique identifier of the event, typically supplied
 *                        by the source system.
 * @param activity        descriptive activity name corresponding to the step
 *                        in the business process.
 * @param correlationKeys list of correlation keys (case identifiers,
 *                        customer IDs, etc.) that determine how this event
 *                        joins with others in a journey.
 * @param timestamp       timestamp when the event occurred or was ingested.
 */
public record EventPayload(
        String eventId,
        String activity,
        List<String> correlationKeys,
        Instant timestamp
) {}