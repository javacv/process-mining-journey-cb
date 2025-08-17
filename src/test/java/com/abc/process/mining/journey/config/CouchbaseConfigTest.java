package com.abc.process.mining.journey.config;

import com.couchbase.client.java.Bucket;
import com.couchbase.client.java.Cluster;
import com.couchbase.client.java.Scope;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

/**
 * Unit tests for {@link CouchbaseConfig} using reflection to set private fields.
 * No real Couchbase instance is required.
 */
public class CouchbaseConfigTest {

    private CouchbaseConfig config;

    @BeforeEach
    void setUp() throws Exception {
        config = new CouchbaseConfig();
        // Inject private @Value fields via reflection
        setField(config, "conn", "couchbase://localhost");
        setField(config, "user", "user");
        setField(config, "pass", "pass");
        setField(config, "bucketName", "stitch");
        setField(config, "scopeName", "app");
        setField(config, "ckmapsColName", "ckmaps");
        setField(config, "journeysColName", "journeys");
    }

    @Test
    void bucketBean_isReturned_andWaitUntilReadyCalled() {
        Cluster mockCluster = mock(Cluster.class);
        Bucket mockBucket = mock(Bucket.class);

        when(mockCluster.bucket("stitch")).thenReturn(mockBucket);

        Bucket bucket = config.bucket(mockCluster);

        assertNotNull(bucket);
        verify(mockCluster).bucket(eq("stitch"));
        // ensure our code tried to wait for readiness
        verify(mockBucket).waitUntilReady(any(Duration.class));
    }

    @Test
    void scopeBean_isReturned() {
        Bucket mockBucket = mock(Bucket.class);
        Scope mockScope = mock(Scope.class);

        when(mockBucket.scope("app")).thenReturn(mockScope);

        Scope scope = config.scope(mockBucket);

        assertNotNull(scope);
        verify(mockBucket).scope(eq("app"));
    }

    @Test
    void collections_areReturned_andReadinessProbeInvoked() {
        Scope mockScope = mock(Scope.class);
        com.couchbase.client.java.Collection mockCk = mock(com.couchbase.client.java.Collection.class);
        com.couchbase.client.java.Collection mockJr = mock(com.couchbase.client.java.Collection.class);

        when(mockScope.collection("ckmaps")).thenReturn(mockCk);
        when(mockScope.collection("journeys")).thenReturn(mockJr);

        // Calls waitForCollection() internally which probes exists("manifest-ping", ...)
        assertNotNull(config.ckmaps(mockScope));
        assertNotNull(config.journeys(mockScope));

        verify(mockScope).collection(eq("ckmaps"));
        verify(mockScope).collection(eq("journeys"));
        // verify that readiness probe was attempted
        verify(mockCk, atLeastOnce()).exists(eq("manifest-ping"), any());
        verify(mockJr, atLeastOnce()).exists(eq("manifest-ping"), any());
    }

    // ----------------- helpers -----------------

    private static void setField(Object target, String fieldName, Object value) throws Exception {
        Field f = target.getClass().getDeclaredField(fieldName);
        f.setAccessible(true);
        f.set(target, value);
    }
}