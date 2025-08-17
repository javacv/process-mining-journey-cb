package com.abc.process.mining.journey.core;

import com.abc.process.mining.journey.model.EventPayload;
import com.couchbase.client.java.json.JsonArray;
import com.couchbase.client.java.json.JsonObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.*;
import java.util.stream.Collectors;
import static com.abc.process.mining.journey.util.Constants.*;
/**
 * Utility class for managing and merging journey documents.
 *
 * <p>Provides helper methods to:
 * <ul>
 *   <li>Create a new journey document.</li>
 *   <li>Select a "winner" journey document from multiple candidates.</li>
 *   <li>Merge new events and correlation keys into an existing journey.</li>
 * </ul>
 *
 * <p>This class is <b>stateless</b> and does not interact with Couchbase directly,
 * making it suitable for unit testing merge semantics.</p>
 */
public class JourneyMerger {


    private static final Logger log = LoggerFactory.getLogger(JourneyMerger.class);

    private JourneyMerger() {}

    /**
     * Creates a new journey document with the first event.
     *
     * @param journeyId the unique journey ID
     * @param cks correlation keys associated with this journey
     * @param e the first {@link EventPayload}
     * @return a new {@link JsonObject} representing the journey
     */
    public static JsonObject newJourneyDoc(String journeyId, Set<String> cks, EventPayload e) {
        return JsonObject.create()
                .put(FIELD_TYPE, "journey")
                .put(FIELD_JOURNEY_ID, journeyId)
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

    /**
     * Selects the "winner" journey among multiple root documents.
     * <p>Winner is the one with the earliest {@code createdAt};
     * ties are broken by journey ID order.</p>
     *
     * @param roots candidate journey documents keyed by ID
     * @return the journey ID of the selected winner
     */
    public static String selectWinner(Map<String, JsonObject> roots) {
        return roots.entrySet().stream()
                .sorted((a,b) -> {
                    var ca = Instant.parse(a.getValue().getString(FIELD_CREATED_AT));
                    var cb = Instant.parse(b.getValue().getString(FIELD_CREATED_AT));
                    int t = ca.compareTo(cb);
                    if (t != 0) return t;
                    return a.getKey().compareTo(b.getKey());
                })
                .map(Map.Entry::getKey)
                .findFirst().orElseThrow();
    }

    /**
     * Merges a new event and correlation keys into the winner journey.
     * Also appends loser IDs into the {@code mergedFrom} array.
     *
     * @param winnerDoc the journey to update
     * @param unionCks correlation keys to merge
     * @param losers loser journey IDs (to record in {@code mergedFrom})
     * @param e new event to merge
     * @return the updated journey document
     */
    public static JsonObject mergeIntoWinner(JsonObject winnerDoc, Set<String> unionCks,
                                             List<String> losers, EventPayload e) {
        // Merge CKs
        Set<String> cks = new HashSet<>(winnerDoc.getArray(FIELD_CKS).toList().stream()
                .map(Object::toString).collect(Collectors.toSet()));
        cks.addAll(unionCks);
        winnerDoc.put(FIELD_CKS, JsonArray.from(new ArrayList<>(cks)));

        // Add event if unique
        var events = winnerDoc.getArray(FIELD_EVENTS);
        boolean present = events.toList().stream()
                .anyMatch(o -> ((Map<?,?>)o).get(EVENT_ID).equals(e.eventId()));
        if (!present) {
            events.add(JsonObject.create()
                    .put(EVENT_ID, e.eventId())
                    .put(EVENT_ACTIVITY, e.activity())
                    .put(EVENT_TIMESTAMP, e.timestamp().toString()));

            winnerDoc.put(FIELD_EVENTS, events);
            winnerDoc.put(FIELD_EVENT_COUNT, winnerDoc.getInt(FIELD_EVENT_COUNT) + 1);

            Instant start = Instant.parse(winnerDoc.getString(FIELD_START_TS));
            Instant end   = Instant.parse(winnerDoc.getString(FIELD_END_TS));
            Instant ts = e.timestamp();
            if (ts.isBefore(start)) winnerDoc.put(FIELD_START_TS, ts.toString());
            if (ts.isAfter(end))    winnerDoc.put(FIELD_END_TS, ts.toString());

            var ac = winnerDoc.getObject(FIELD_ACTIVITY_COUNTS);
            ac.put(e.activity(), Optional.ofNullable(ac.getInt(e.activity())).orElse(0) + 1);
        }

        // Record losers
        if (!losers.isEmpty()) {
            var mf = winnerDoc.getArray(FIELD_MERGED_FROM);
            losers.forEach(mf::add);
        }
        return winnerDoc;
    }
}