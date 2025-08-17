package com.abc.process.mining.journey.util;

/**
 * Centralized constants used throughout the Journey Stitching service.
 * <p>
 * These constants cover:
 * <ul>
 *   <li>Field names for documents and events stored in Couchbase.</li>
 *   <li>Key prefixes for Couchbase document identifiers.</li>
 *   <li>Kafka configuration property names.</li>
 *   <li>Couchbase collection names.</li>
 *   <li>Lock management configuration keys.</li>
 * </ul>
 *
 * <p>Using centralized constants reduces duplication, prevents typos,
 * and makes refactoring easier.</p>
 */
public class Constants {

    // ----------------- Document field names -----------------

    /** Generic type field for documents. */
    public static final String FIELD_TYPE = "_type";

    /** Journey identifier field. */
    public static final String FIELD_JOURNEY_ID = "journeyId";

    /** Timestamp when the journey was created. */
    public static final String FIELD_CREATED_AT = "createdAt";

    /** Field indicating whether the journey is active. */
    public static final String FIELD_ACTIVE = "active";

    /** Field for correlation keys list. */
    public static final String FIELD_CKS = "cks";

    /** Field for the list of events within a journey. */
    public static final String FIELD_EVENTS = "events";

    /** Field for total number of events in a journey. */
    public static final String FIELD_EVENT_COUNT = "eventCount";

    /** Field for journey start timestamp. */
    public static final String FIELD_START_TS = "startTs";

    /** Field for journey end timestamp. */
    public static final String FIELD_END_TS = "endTs";

    /** Field mapping activities to their counts. */
    public static final String FIELD_ACTIVITY_COUNTS = "activityCounts";

    /** Field representing the journeys merged from others. */
    public static final String FIELD_MERGED_FROM = "mergedFrom";

    /** Field representing the journey this one was merged into. */
    public static final String FIELD_MERGED_INTO = "mergedInto";

    // ----------------- Event field names -----------------

    /** Event identifier field. */
    public static final String EVENT_ID = "id";

    /** Event activity field. */
    public static final String EVENT_ACTIVITY = "act";

    /** Event timestamp field. */
    public static final String EVENT_TIMESTAMP = "ts";

    // ----------------- Locking fields -----------------

    /** Correlation key field. */
    public static final String FIELD_CK = "ck";

    /** Timestamp of last update. */
    public static final String FIELD_LAST_UPDATED = "lastUpdated";

    /** Lock marker field. */
    public static final String FIELD_LOCK = "lock";

    /** Owner of the current lock. */
    public static final String FIELD_LOCK_OWNER = "owner";

    /** Lock token value. */
    public static final String FIELD_LOCK_TOKEN = "token";

    /** Expiration time of the lock. */
    public static final String FIELD_LOCK_EXPIRES_AT = "expiresAt";

    // ----------------- Document key prefixes -----------------

    /** Prefix for correlation key documents. */
    public static final String CK_PREFIX = "ck::";

    /** Prefix for journey documents. */
    public static final String JOURNEY_PREFIX = "journey::";

    // ----------------- Kafka -----------------

    /** Spring property key for the Kafka topic name. */
    public static final String KAFKA_TOPIC_PROPERTY = "stitch.kafka.topic";

    // ----------------- Couchbase collections -----------------

    /** Couchbase collection name for correlation key mappings. */
    public static final String CKMAPS_COLLECTION = "ckmaps";

    /** Couchbase collection name for journey documents. */
    public static final String JOURNEYS_COLLECTION = "journeys";

    // ----------------- Lock configuration properties -----------------

    /** Spring property key for lock TTL (milliseconds). */
    public static final String LOCK_TTL = "stitch.locks.ttlMillis";

    /** Spring property key for minimum lock retry backoff (milliseconds). */
    public static final String LOCK_BACKOFF_MIN = "stitch.locks.retryBackoffMinMillis";

    /** Spring property key for maximum lock retry backoff (milliseconds). */
    public static final String LOCK_BACKOFF_MAX = "stitch.locks.retryBackoffMaxMillis";

    /** Spring property key for maximum number of lock retries. */
    public static final String LOCK_RETRY_MAX = "stitch.locks.retryMax";
    public static final String KEY_PREFIX = "ck::";


    /**
     * Private constructor to prevent instantiation.
     */
    private Constants() {}
}
