package com.abc.process.mining.journey.core;

import com.abc.process.mining.journey.model.EventPayload;
import com.couchbase.client.core.error.CasMismatchException;
import com.couchbase.client.core.msg.kv.DurabilityLevel;
import com.couchbase.client.java.Collection;
import com.couchbase.client.java.json.JsonArray;
import com.couchbase.client.java.json.JsonObject;
import com.couchbase.client.java.kv.GetResult;
import com.couchbase.client.java.kv.InsertOptions;
import com.couchbase.client.java.kv.ReplaceOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.*;

import static com.abc.process.mining.journey.util.Constants.*;

/**
 * Journey stitcher service.
 * <p>
 * Responsibilities:
 * <ul>
 *   <li>Acquire locks for all correlation keys (CKs) in an event</li>
 *   <li>Discover existing journey roots referenced by those CKs</li>
 *   <li>Select/create a winner journey and merge CKs + event</li>
 *   <li>Repoint all CK mappings to the winner journey</li>
 *   <li>Release all locks</li>
 * </ul>
 * <p>
 * State is stored only in two collections:
 * <ul>
 *   <li><b>ckmaps</b>: documents keyed as {@code ck::<CK>} that map CK to {@code journeyId}</li>
 *   <li><b>journeys</b>: documents keyed as {@code journey::<UUID>} representing the journey</li>
 * </ul>
 */
public class StitchService {
    private static final Logger log = LoggerFactory.getLogger(StitchService.class);

    private final Collection ckmaps;
    private final Collection journeys;
    private final LockManager lockManager;
    private final long backoffMin;
    private final long backoffMax;
    private final int retryMax;

    /**
     * Production constructor; creates its own {@link LockManager}.
     */
    public StitchService(Collection ckmaps, Collection journeys,
                         long lockTtlMillis, long backoffMin, long backoffMax, int retryMax) {
        this(ckmaps, journeys, new LockManager(ckmaps, lockTtlMillis), backoffMin, backoffMax, retryMax);
    }

    /**
     * Testing/advanced constructor with injectable {@link LockManager}.
     */
    StitchService(Collection ckmaps, Collection journeys, LockManager lockManager,
                  long backoffMin, long backoffMax, int retryMax) {
        this.ckmaps = ckmaps;
        this.journeys = journeys;
        this.lockManager = lockManager;
        this.backoffMin = backoffMin;
        this.backoffMax = backoffMax;
        this.retryMax = retryMax;
    }

    /**
     * Processes a single event under a consumer owner id (e.g., Kafka partition id).
     * <ol>
     *   <li>Acquire locks on the event’s CKs (sorted order to avoid deadlocks)</li>
     *   <li>Read CK maps to find existing root journeys</li>
     *   <li>Select/create winner journey, merge CKs and event</li>
     *   <li>Repoint all CKs to the winner journey (optimistic CAS)</li>
     *   <li>Release all locks</li>
     * </ol>
     *
     * @param e             event payload
     * @param consumerOwner identifier of the consumer (e.g., partition id)
     * @throws RuntimeException if retries are exhausted or an unexpected error occurs
     */
    public void process(EventPayload e, String consumerOwner) {
        // Sort CKs for consistent lock order
        List<String> cks = new ArrayList<>(new HashSet<>(e.correlationKeys()));
        Collections.sort(cks);

        int attempts = 0;
        while (true) {
            attempts++;
            List<LockManager.Lock> locks = new ArrayList<>();
            try {
                // 1) acquire locks on event CKs
                for (String ck : cks) {
                    var l = lockManager.tryLock(ck, consumerOwner);
                    if (l.isEmpty()) throw new Retry("lock-failed");
                    locks.add(l.get());
                }

                // 2) discover existing roots
                Set<String> roots = new HashSet<>();
                for (String ck : cks) {
                    JsonObject ckdoc = ckmaps.get(CK_PREFIX + ck).contentAsObject();
                    String jId = ckdoc.getString(FIELD_JOURNEY_ID);
                    if (jId != null) roots.add(jId);
                }

                // 3) fetch root journey docs
                Map<String, JsonObject> rootDocs = new HashMap<>();
                for (String r : roots) {
                    rootDocs.put(r, journeys.get(r).contentAsObject());
                }

                // 4) union CKs we must lock if merging
                Set<String> unionCks = new HashSet<>(cks);
                for (JsonObject jd : rootDocs.values()) {
                    JsonArray arr = jd.getArray(FIELD_CKS);
                    if (arr != null) {
                        for (Object x : arr) unionCks.add((String) x);
                    }
                }
                // extend locks to include unionCks
                List<String> toLock = unionCks.stream()
                        .filter(ck -> locks.stream().noneMatch(l -> l.ck().equals(ck)))
                        .sorted()
                        .toList();
                for (String ck : toLock) {
                    var l = lockManager.tryLock(ck, consumerOwner);
                    if (l.isEmpty()) throw new Retry("extend-lock-failed");
                    locks.add(l.get());
                }

                // 5) select/create winner & merge
                String winnerId;
                JsonObject winnerDoc;
                if (rootDocs.isEmpty()) {
                    winnerId = JOURNEY_PREFIX + java.util.UUID.randomUUID();
                    winnerDoc = newJourney(winnerId, unionCks, e);
                    journeys.insert(winnerId, winnerDoc,
                            InsertOptions.insertOptions().durability(DurabilityLevel.NONE));
                } else if (rootDocs.size() == 1) {
                    winnerId = rootDocs.keySet().iterator().next();
                    winnerDoc = rootDocs.get(winnerId);
                    winnerDoc = mergeIntoWinner(winnerId, winnerDoc, unionCks, List.of(), e);
                } else {
                    winnerId = selectWinner(rootDocs);
                    winnerDoc = rootDocs.get(winnerId);
                    List<String> losers = rootDocs.keySet().stream()
                            .filter(x -> !x.equals(winnerId)).toList();
                    winnerDoc = mergeIntoWinner(winnerId, winnerDoc, unionCks, losers, e);
                    // deactivate losers
                    for (String loser : losers) {
                        try {
                            JsonObject ldoc = journeys.get(loser).contentAsObject();
                            ldoc.put(FIELD_ACTIVE, false).put(FIELD_MERGED_INTO, winnerId);
                            journeys.replace(loser, ldoc,
                                    ReplaceOptions.replaceOptions().durability(DurabilityLevel.NONE));
                        } catch (Exception ex) {
                            log.warn("loser replace failed {} {}", loser, ex.toString());
                        }
                    }
                }

                // 6) repoint all ckmaps to winner
                for (String ck : unionCks) {
                    String key = CK_PREFIX + ck;
                    GetResult gr = ckmaps.get(key);
                    JsonObject obj = gr.contentAsObject();
                    obj.put(FIELD_JOURNEY_ID, winnerId)
                            .put(FIELD_LAST_UPDATED, Instant.now().toString());
                    ckmaps.replace(key, obj,
                            ReplaceOptions.replaceOptions().cas(gr.cas()).durability(DurabilityLevel.NONE));
                }

                // 7) unlock all
                for (var l : locks) lockManager.unlock(l.ck(), l.owner(), l.token());
                return; // success

            } catch (Retry r) {
                for (var l : locks) lockManager.unlock(l.ck(), l.owner(), l.token());
                if (attempts >= retryMax) throw new RuntimeException("retry-exhausted: " + r.reason);
                sleepJitter(backoffMin, backoffMax);
            } catch (CasMismatchException cas) {
                for (var l : locks) lockManager.unlock(l.ck(), l.owner(), l.token());
                if (attempts >= retryMax) throw cas;
                sleepJitter(backoffMin, backoffMax);
            } catch (Exception ex) {
                for (var l : locks) lockManager.unlock(l.ck(), l.owner(), l.token());
                throw new RuntimeException(ex);
            }
        }
    }

    /** Creates a new journey document initialized with the first event. */
    private JsonObject newJourney(String id, Set<String> cks, EventPayload e) {
        return JsonObject.create()
                .put(FIELD_TYPE, "journey")
                .put(FIELD_JOURNEY_ID, id)
                .put(FIELD_CREATED_AT, Instant.now().toString())
                .put(FIELD_ACTIVE, true)
                .put(FIELD_CKS, JsonArray.from(new ArrayList<>(cks)))
                .put(FIELD_EVENTS, JsonArray.from(
                        JsonObject.create()
                                .put(EVENT_ID, e.eventId())
                                .put(EVENT_ACTIVITY, e.activity())
                                .put(EVENT_TIMESTAMP, e.timestamp().toString())
                ))
                .put(FIELD_EVENT_COUNT, 1)
                .put(FIELD_START_TS, e.timestamp().toString())
                .put(FIELD_END_TS, e.timestamp().toString())
                .put(FIELD_ACTIVITY_COUNTS, JsonObject.create().put(e.activity(), 1))
                .put(FIELD_MERGED_FROM, JsonArray.create());
    }

    /** Selects the winner journey deterministically (oldest {@code createdAt}, then by id). */
    private String selectWinner(Map<String, JsonObject> roots) {
        return roots.entrySet().stream()
                .sorted((a, b) -> {
                    var ca = Instant.parse(a.getValue().getString(FIELD_CREATED_AT));
                    var cb = Instant.parse(b.getValue().getString(FIELD_CREATED_AT));
                    int t = ca.compareTo(cb);
                    if (t != 0) return t;
                    return a.getKey().compareTo(b.getKey());
                })
                .map(Map.Entry::getKey)
                .findFirst()
                .orElseThrow();
    }

    /** Merges CKs & event into the winner journey and persists via optimistic replace (CAS). */
    private JsonObject mergeIntoWinner(String winnerId, JsonObject winnerDoc, Set<String> unionCks,
                                       List<String> losers, EventPayload e) {
        // merge CKs
        Set<String> newCks = new HashSet<>(
                winnerDoc.getArray(FIELD_CKS).toList().stream()
                        .map(Object::toString).collect(java.util.stream.Collectors.toSet())
        );
        newCks.addAll(unionCks);
        winnerDoc.put(FIELD_CKS, JsonArray.from(new ArrayList<>(newCks)));

        // add event if unique
        var events = winnerDoc.getArray(FIELD_EVENTS);
        boolean present = events.toList().stream()
                .anyMatch(o -> Objects.equals(((Map<?, ?>) o).get(EVENT_ID), e.eventId()));
        if (!present) {
            events.add(JsonObject.create()
                    .put(EVENT_ID, e.eventId())
                    .put(EVENT_ACTIVITY, e.activity())
                    .put(EVENT_TIMESTAMP, e.timestamp().toString()));
            winnerDoc.put(FIELD_EVENTS, events);
            winnerDoc.put(FIELD_EVENT_COUNT, winnerDoc.getInt(FIELD_EVENT_COUNT) + 1);

            // timestamps
            Instant start = Instant.parse(winnerDoc.getString(FIELD_START_TS));
            Instant end = Instant.parse(winnerDoc.getString(FIELD_END_TS));
            Instant ts = e.timestamp();
            if (ts.isBefore(start)) winnerDoc.put(FIELD_START_TS, ts.toString());
            if (ts.isAfter(end)) winnerDoc.put(FIELD_END_TS, ts.toString());

            // activityCounts
            var ac = winnerDoc.getObject(FIELD_ACTIVITY_COUNTS);
            ac.put(e.activity(), Optional.ofNullable(ac.getInt(e.activity())).orElse(0) + 1);
        }

        // mergedFrom
        if (!losers.isEmpty()) {
            var mf = winnerDoc.getArray(FIELD_MERGED_FROM);
            losers.forEach(mf::add);
        }

        // optimistic replace
        GetResult gr = journeys.get(winnerId);
        journeys.replace(winnerId, winnerDoc,
                ReplaceOptions.replaceOptions().cas(gr.cas()).durability(DurabilityLevel.NONE));
        return winnerDoc;
    }

    /** Sleeps a random jitter in [minMs, maxMs]. */
    private void sleepJitter(long minMs, long maxMs) {
        long d = minMs + (long) (Math.random() * (maxMs - minMs + 1));
        try {
            Thread.sleep(d);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        }
    }

    /** Marker exception to trigger retry with backoff/jitter. */
    private static class Retry extends RuntimeException {
        final String reason;
        Retry(String r) { super(r); this.reason = r; }
    }
}