package com.abc.process.mining.journey.core;

import com.couchbase.client.core.error.CasMismatchException;
import com.couchbase.client.core.error.DocumentExistsException;
import com.couchbase.client.core.msg.kv.DurabilityLevel;
import com.couchbase.client.java.Collection;
import com.couchbase.client.java.kv.*;
import com.couchbase.client.java.json.JsonObject;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import static com.abc.process.mining.journey.util.Constants.*;

import static com.couchbase.client.java.kv.MutateInOptions.mutateInOptions;

/**
 * Manages ephemeral per-correlation-key (CK) locks stored inside the Couchbase {@code ckmaps} collection.
 *
 * <p>The lock is implemented as a sub-document field ({@code lock}) with fields:
 * <ul>
 *   <li>{@code owner} – the logical owner of the lock (service/component).</li>
 *   <li>{@code token} – unique token to differentiate lock attempts.</li>
 *   <li>{@code expiresAt} – timestamp in millis when lock automatically expires.</li>
 * </ul>
 *
 * <p>Locking semantics:
 * <ul>
 *   <li>Acquisition uses CAS to ensure only one writer can acquire the lock.</li>
 *   <li>If a lock exists but has expired, a new owner may acquire it.</li>
 *   <li>Locks auto-expire based on {@code ttlMillis} provided in constructor.</li>
 * </ul>
 */
public class LockManager {

    private final Collection ckmaps;
    private final long ttlMillis;

    /**
     * Immutable representation of an acquired lock.
     *
     * @param ck correlation key
     * @param owner lock owner
     * @param token unique token assigned at lock acquisition
     */
    public record Lock(String ck, String owner, String token) {}

    /**
     * Constructs a {@link LockManager}.
     *
     * @param ckmaps Couchbase collection where locks are stored
     * @param ttlMillis lock time-to-live in milliseconds
     */
    public LockManager(Collection ckmaps, long ttlMillis) {
        this.ckmaps = ckmaps;
        this.ttlMillis = ttlMillis;
    }

    /**
     * Attempts to acquire a lock for the given correlation key.
     *
     * <p>If the lock is already held and has not expired, returns {@link Optional#empty()}.
     * Otherwise, inserts/updates the lock sub-document atomically via CAS.</p>
     *
     * @param ck correlation key
     * @param owner owner requesting the lock
     * @return {@link Optional} containing a {@link Lock} if successful, empty otherwise
     */
    public Optional<Lock> tryLock(String ck, String owner) {
        final String key = KEY_PREFIX + ck;
        final long now = System.currentTimeMillis();
        final long expiresAt = now + ttlMillis;
        final String token = UUID.randomUUID().toString();

        // ensure base document exists
        try {
            ckmaps.insert(key, JsonObject.create()
                    .put(FIELD_TYPE, "ckmap")
                    .put(FIELD_CK, ck)
                    .put(FIELD_JOURNEY_ID, JsonObject.NULL)
                    .put(FIELD_LAST_UPDATED, Instant.now().toString()));
        } catch (DocumentExistsException ignored) {}

        GetResult gr = ckmaps.get(key);
        JsonObject obj = gr.contentAsObject();
        JsonObject lock = obj.getObject(FIELD_LOCK);

        boolean canLock = (lock == null) || (lock.getLong(FIELD_LOCK_EXPIRES_AT) < now);
        if (!canLock) return Optional.empty();

        // attempt to write lock atomically with CAS
        try {
            ckmaps.mutateIn(key,
                    java.util.List.of(
                            MutateInSpec.upsert(FIELD_LOCK, JsonObject.create()
                                    .put(FIELD_LOCK_OWNER, owner)
                                    .put(FIELD_LOCK_TOKEN, token)
                                    .put(FIELD_LOCK_EXPIRES_AT, expiresAt))
                    ),
                    mutateInOptions().cas(gr.cas()).durability(DurabilityLevel.NONE)
            );
            return Optional.of(new Lock(ck, owner, token));
        } catch (CasMismatchException e) {
            return Optional.empty();
        }
    }

    /**
     * Releases a lock if and only if the provided owner and token match the stored values.
     * <p>If the lock has already expired or belongs to another owner, nothing happens.</p>
     *
     * @param ck correlation key
     * @param owner expected lock owner
     * @param token expected lock token
     */
    public void unlock(String ck, String owner, String token) {
        final String key = KEY_PREFIX + ck;
        try {
            GetResult gr = ckmaps.get(key);
            JsonObject obj = gr.contentAsObject();
            JsonObject lock = obj.getObject(FIELD_LOCK);
            if (lock != null &&
                    owner.equals(lock.getString(FIELD_LOCK_OWNER)) &&
                    token.equals(lock.getString(FIELD_LOCK_TOKEN))) {
                ckmaps.mutateIn(key,
                        java.util.List.of(MutateInSpec.remove(FIELD_LOCK)),
                        mutateInOptions().cas(gr.cas()).durability(DurabilityLevel.NONE));
            }
        } catch (Exception ignored) {}
    }
}