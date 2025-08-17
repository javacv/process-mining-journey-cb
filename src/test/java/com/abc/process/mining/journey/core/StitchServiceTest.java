package com.abc.process.mining.journey.core;

import com.abc.process.mining.journey.model.EventPayload;
import com.couchbase.client.java.Collection;
import com.couchbase.client.java.json.JsonObject;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

import static org.mockito.Mockito.*;
import com.couchbase.client.java.kv.GetResult;
import static org.junit.jupiter.api.Assertions.*;


/**
 * Unit tests for {@link StitchService}.
 */
public class StitchServiceTest {

    private Collection ckmaps;
    private Collection journeys;
    private LockManager lockManager;
    private StitchService stitchService;

    @BeforeEach
    void setUp() {
        ckmaps = mock(Collection.class);
        journeys = mock(Collection.class);
        lockManager = mock(LockManager.class);

        // Backoff + retry small for tests
        stitchService = new StitchService(ckmaps, journeys, lockManager, 1, 2, 1);
    }

    @Test
    @DisplayName("process(): creates a new journey when no roots exist")
    void testProcessCreatesNewJourney() {
        // Arrange
        EventPayload e = new EventPayload("E1", "Credit Check", List.of("CK1"), Instant.now());

        // Mock LockManager to always succeed
        LockManager.Lock lock = new LockManager.Lock("CK1", "owner", "token");
        when(lockManager.tryLock(anyString(), anyString())).thenReturn(Optional.of(lock));

        // Mock ckmaps.get() to return a fake doc without journeyId
        JsonObject ckdoc = JsonObject.create();
        when(ckmaps.get("ck::CK1")).thenReturn(mockGetResult(ckdoc));

        // Mock journeys.insert() to do nothing
        doNothing().when(journeys).insert(anyString(), any(JsonObject.class), any());

        // Mock journeys.get() to return empty when checked later
        when(journeys.get(anyString())).thenReturn(mockGetResult(JsonObject.create()));

        // Act + Assert (should not throw)
        assertDoesNotThrow(() -> stitchService.process(e, "owner"));
    }

    @Test
    @DisplayName("process(): retries if lock acquisition fails")
    void testProcessRetriesOnLockFailure() {
        // Arrange
        EventPayload e = new EventPayload("E2", "Identity Verification", List.of("CK2"), Instant.now());

        // LockManager returns empty (simulate lock failure)
        when(lockManager.tryLock(anyString(), anyString())).thenReturn(Optional.empty());

        // Act + Assert
        RuntimeException ex = assertThrows(RuntimeException.class, () -> stitchService.process(e, "owner"));
        assertTrue(ex.getMessage().contains("retry-exhausted"));
    }

    // --- helper to mock GetResult with JsonObject ---
    private GetResult mockGetResult(JsonObject obj) {
        GetResult gr = mock(GetResult.class);
        when(gr.contentAsObject()).thenReturn(obj);
        when(gr.cas()).thenReturn(1L);
        return gr;
    }
}
