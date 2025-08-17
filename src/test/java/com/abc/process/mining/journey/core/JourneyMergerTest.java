package com.abc.process.mining.journey.core;

import com.abc.process.mining.journey.model.EventPayload;
import com.couchbase.client.java.json.JsonArray;
import com.couchbase.client.java.json.JsonObject;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.*;

import static com.abc.process.mining.journey.util.Constants.*;
import static org.junit.jupiter.api.Assertions.*;

public class JourneyMergerTest {

    private EventPayload ev(String id, String act, String isoTs) {
        return new EventPayload(id, act, Arrays.asList("CK12","CK13"),Instant.parse(isoTs));
    }

    @Test
    void newJourneyDoc_initializes_all_core_fields() {
        EventPayload e = ev("E1", "Start", "2025-01-01T00:00:00Z");
        Set<String> cks = Set.of("CK1", "CK2");

        JsonObject doc = JourneyMerger.newJourneyDoc("J1", cks, e);

        assertEquals("journey", doc.getString(FIELD_TYPE));
        assertEquals("J1", doc.getString(FIELD_JOURNEY_ID));
        assertTrue(doc.getBoolean(FIELD_ACTIVE));
        assertEquals(1, doc.getInt(FIELD_EVENT_COUNT));

        // CKs present
        List<?> ckList = doc.getArray(FIELD_CKS).toList();
        assertTrue(ckList.contains("CK1"));
        assertTrue(ckList.contains("CK2"));

        // events array with first event
        JsonArray events = doc.getArray(FIELD_EVENTS);
        assertEquals(1, events.size());
        JsonObject e0 = (JsonObject) events.get(0);
        assertEquals("E1", e0.get(EVENT_ID));
        assertEquals("Start", e0.get(EVENT_ACTIVITY));
        assertEquals("2025-01-01T00:00:00Z", e0.get(EVENT_TIMESTAMP));

        // time window initialized
        assertEquals("2025-01-01T00:00:00Z", doc.getString(FIELD_START_TS));
        assertEquals("2025-01-01T00:00:00Z", doc.getString(FIELD_END_TS));

        // activity counts
        JsonObject ac = doc.getObject(FIELD_ACTIVITY_COUNTS);
        assertEquals(1, ac.getInt("Start"));

        // mergedFrom starts empty
        assertEquals(0, doc.getArray(FIELD_MERGED_FROM).size());
    }

    @Test
    void selectWinner_picks_earliest_createdAt_then_breaks_ties_by_id() {
        JsonObject j1 = JsonObject.create().put(FIELD_CREATED_AT, "2020-01-01T00:00:00Z");
        JsonObject j2 = JsonObject.create().put(FIELD_CREATED_AT, "2021-01-01T00:00:00Z");
        JsonObject j3 = JsonObject.create().put(FIELD_CREATED_AT, "2020-01-01T00:00:00Z"); // tie on time

        Map<String, JsonObject> roots = new HashMap<>();
        roots.put("Kappa", j2);
        roots.put("Alpha", j1);
        roots.put("Beta", j3);

        // Earliest createdAt is 2020-01-01; tie between Alpha & Beta; pick lexicographically smaller id => "Alpha"
        assertEquals("Alpha", JourneyMerger.selectWinner(roots));
    }

    @Test
    void mergeIntoWinner_adds_unique_event_updates_window_and_counts_and_CKs_and_mergedFrom() {
        // base doc with first event on Jan 02
        JsonObject doc = JourneyMerger.newJourneyDoc("JX", Set.of("CK1"), ev("E1", "Start", "2025-01-02T00:00:00Z"));

        // merge a newer event and extra CK + losers
        JsonObject updated = JourneyMerger.mergeIntoWinner(
                doc,
                Set.of("CK2", "CK3"),
                List.of("L1", "L2"),
                ev("E2", "Check", "2025-01-03T00:00:00Z")
        );

        // event count increased
        assertEquals(2, updated.getInt(FIELD_EVENT_COUNT));

        // window end extended to Jan 03 (start stays Jan 02)
        assertEquals("2025-01-02T00:00:00Z", updated.getString(FIELD_START_TS));
        assertEquals("2025-01-03T00:00:00Z", updated.getString(FIELD_END_TS));

        // CK union contains CK1 CK2 CK3
        List<?> ckList = updated.getArray(FIELD_CKS).toList();
        assertTrue(ckList.containsAll(List.of("CK1", "CK2", "CK3")));

        // activity counts incremented for "Check"
        assertEquals(1, updated.getObject(FIELD_ACTIVITY_COUNTS).getInt("Start"));
        assertEquals(1, updated.getObject(FIELD_ACTIVITY_COUNTS).getInt("Check"));

        // losers recorded
        List<?> losers = updated.getArray(FIELD_MERGED_FROM).toList();
        assertTrue(losers.containsAll(List.of("L1", "L2")));
    }

    @Test
    void mergeIntoWinner_is_idempotent_for_same_eventId() {
        JsonObject doc = JourneyMerger.newJourneyDoc("JZ", Set.of("CK1"), ev("E1", "Start", "2025-01-02T00:00:00Z"));

        // try merging the same event again; nothing should change
        JsonObject updated = JourneyMerger.mergeIntoWinner(
                doc,
                Set.of("CK1"),               // same CK doesn't change
                Collections.emptyList(),
                ev("E1", "Start", "2025-01-02T00:00:00Z")
        );

        assertEquals(1, updated.getInt(FIELD_EVENT_COUNT));
        assertEquals(1, updated.getArray(FIELD_EVENTS).size());
        assertEquals("2025-01-02T00:00:00Z", updated.getString(FIELD_START_TS));
        assertEquals("2025-01-02T00:00:00Z", updated.getString(FIELD_END_TS));
        assertEquals(1, updated.getObject(FIELD_ACTIVITY_COUNTS).getInt("Start"));
    }

    @Test
    void mergeIntoWinner_updates_start_when_earlier_event_arrives() {
        JsonObject doc = JourneyMerger.newJourneyDoc("JY", Set.of("CK1"), ev("E2", "Start", "2025-01-05T00:00:00Z"));

        // earlier event arrives (backfill)
        JsonObject updated = JourneyMerger.mergeIntoWinner(
                doc,
                Set.of("CK2"),
                Collections.emptyList(),
                ev("E1", "Prep", "2025-01-01T00:00:00Z")
        );

        assertEquals("2025-01-01T00:00:00Z", updated.getString(FIELD_START_TS)); // moved earlier
        assertEquals("2025-01-05T00:00:00Z", updated.getString(FIELD_END_TS));   // unchanged end
        assertEquals(2, updated.getInt(FIELD_EVENT_COUNT));
        assertEquals(1, updated.getObject(FIELD_ACTIVITY_COUNTS).getInt("Prep"));
    }
}
