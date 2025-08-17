package com.abc.process.mining.journey.core;

import com.couchbase.client.core.error.CasMismatchException;
import com.couchbase.client.core.error.DocumentExistsException;
import com.couchbase.client.java.Collection;
import com.couchbase.client.java.json.JsonObject;
import com.couchbase.client.java.kv.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Instant;
import java.util.Optional;

import static com.abc.process.mining.journey.core.LockManager.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static com.abc.process.mining.journey.util.Constants.*;

@ExtendWith(MockitoExtension.class)
public class LockManagerTest {

    /** Helper to make a stubbed GetResult with content+CAS. */
    private static GetResult mockGetResult(JsonObject doc, long cas) {
        GetResult gr = mock(GetResult.class);
        when(gr.contentAsObject()).thenReturn(doc);
        when(gr.cas()).thenReturn(cas);
        return gr;
    }

    @Test
    void tryLock_acquires_when_no_lock_present() {
        Collection ckmaps = mock(Collection.class);

        // Insert is attempted to ensure base doc exists.
        MutationResult insertRes = mock(MutationResult.class);
        when(ckmaps.insert(anyString(), any(JsonObject.class))).thenReturn(insertRes);

        // Base document returned by get() has NO 'lock' field
        JsonObject base = JsonObject.create()
                .put(FIELD_TYPE, "ckmap")
                .put(FIELD_CK, "CK1")
                .put(FIELD_JOURNEY_ID, JsonObject.NULL)
                .put(FIELD_LAST_UPDATED, Instant.now().toString());
        when(ckmaps.get(KEY_PREFIX + "CK1")).thenReturn(mockGetResult(base, 111L));

        // mutateIn upserts the lock; return a mutation result
        MutationResult mutRes = mock(MutationResult.class);
        when(ckmaps.mutateIn(eq(KEY_PREFIX + "CK1"), anyList(), any(MutateInOptions.class)))
                .thenReturn((MutateInResult) mutRes);

        LockManager lm = new LockManager(ckmaps, 5_000);

        Optional<Lock> got = lm.tryLock("CK1", "svc-A");
        assertTrue(got.isPresent());
        assertEquals("CK1", got.get().ck());
        assertEquals("svc-A", got.get().owner());

        verify(ckmaps).insert(eq(KEY_PREFIX + "CK1"), any(JsonObject.class));
        verify(ckmaps).get(eq(KEY_PREFIX + "CK1"));
        verify(ckmaps).mutateIn(eq(KEY_PREFIX + "CK1"), anyList(), any(MutateInOptions.class));
    }

    @Test
    void tryLock_denied_when_not_expired() {
        Collection ckmaps = mock(Collection.class);

        // Insert may be attempted; simulate "already exists"
        when(ckmaps.insert(anyString(), any(JsonObject.class)))
                .thenThrow(new DocumentExistsException(null));

        long future = System.currentTimeMillis() + 60_000;
        JsonObject withLock = JsonObject.create()
                .put(FIELD_LOCK, JsonObject.create()
                        .put(FIELD_LOCK_OWNER, "other")
                        .put(FIELD_LOCK_TOKEN, "t-xyz")
                        .put(FIELD_LOCK_EXPIRES_AT, future));

        when(ckmaps.get(KEY_PREFIX + "CK2"))
                .thenReturn(mockGetResult(withLock, 222L));

        // No mutateIn should occur because lock isn't expired
        LockManager lm = new LockManager(ckmaps, 5_000);

        Optional<Lock> got = lm.tryLock("CK2", "svc-A");
        assertTrue(got.isEmpty());

        verify(ckmaps).insert(eq(KEY_PREFIX + "CK2"), any(JsonObject.class));
        verify(ckmaps).get(eq(KEY_PREFIX + "CK2"));
        verify(ckmaps, never()).mutateIn(anyString(), anyList(), any(MutateInOptions.class));
    }

    @Test
    void tryLock_expired_but_cas_race_returns_empty() {
        Collection ckmaps = mock(Collection.class);

        // Insert may be attempted; pretend it already exists
        when(ckmaps.insert(anyString(), any(JsonObject.class)))
                .thenThrow(new DocumentExistsException(null));

        long past = System.currentTimeMillis() - 1;
        JsonObject expired = JsonObject.create()
                .put(FIELD_LOCK, JsonObject.create()
                        .put(FIELD_LOCK_OWNER, "other")
                        .put(FIELD_LOCK_TOKEN, "t-abc")
                        .put(FIELD_LOCK_EXPIRES_AT, past));

        when(ckmaps.get(KEY_PREFIX + "CK3"))
                .thenReturn(mockGetResult(expired, 333L));

        // CAS race: mutateIn throws CasMismatchException
        when(ckmaps.mutateIn(eq(KEY_PREFIX + "CK3"), anyList(), any(MutateInOptions.class)))
                .thenThrow(new CasMismatchException(null));

        LockManager lm = new LockManager(ckmaps, 5_000);

        Optional<Lock> got = lm.tryLock("CK3", "svc-A");
        assertTrue(got.isEmpty());

        verify(ckmaps).insert(eq(KEY_PREFIX + "CK3"), any(JsonObject.class));
        verify(ckmaps).get(eq(KEY_PREFIX + "CK3"));
        verify(ckmaps).mutateIn(eq(KEY_PREFIX + "CK3"), anyList(), any(MutateInOptions.class));
    }

    @Test
    void unlock_removes_lock_when_owner_and_token_match() {
        Collection ckmaps = mock(Collection.class);

        JsonObject withLock = JsonObject.create()
                .put(FIELD_LOCK, JsonObject.create()
                        .put(FIELD_LOCK_OWNER, "svc-A")
                        .put(FIELD_LOCK_TOKEN, "tok-1")
                        .put(FIELD_LOCK_EXPIRES_AT, System.currentTimeMillis() + 60_000));

        when(ckmaps.get(KEY_PREFIX + "CK4"))
                .thenReturn(mockGetResult(withLock, 444L));

        MutationResult mutRes = mock(MutationResult.class);
        when(ckmaps.mutateIn(eq(KEY_PREFIX + "CK4"), anyList(), any(MutateInOptions.class)))
                .thenReturn((MutateInResult) mutRes);

        LockManager lm = new LockManager(ckmaps, 5_000);
        lm.unlock("CK4", "svc-A", "tok-1");

        verify(ckmaps).get(eq(KEY_PREFIX + "CK4"));
        verify(ckmaps).mutateIn(eq(KEY_PREFIX + "CK4"),
                argThat(specs -> specs.size() == 1 && specs.get(0) instanceof MutateInSpec),
                any(MutateInOptions.class));
    }

    @Test
    void unlock_noop_on_mismatch() {
        Collection ckmaps = mock(Collection.class);

        JsonObject withLock = JsonObject.create()
                .put(FIELD_LOCK, JsonObject.create()
                        .put(FIELD_LOCK_OWNER, "svc-B")
                        .put(FIELD_LOCK_TOKEN, "other-token")
                        .put(FIELD_LOCK_EXPIRES_AT, System.currentTimeMillis() + 60_000));

        when(ckmaps.get(KEY_PREFIX + "CK5"))
                .thenReturn(mockGetResult(withLock, 555L));

        LockManager lm = new LockManager(ckmaps, 5_000);
        lm.unlock("CK5", "svc-A", "tok-1");

        verify(ckmaps).get(eq(KEY_PREFIX + "CK5"));
        verify(ckmaps, never()).mutateIn(eq(KEY_PREFIX + "CK5"), anyList(), any(MutateInOptions.class));
    }
}
