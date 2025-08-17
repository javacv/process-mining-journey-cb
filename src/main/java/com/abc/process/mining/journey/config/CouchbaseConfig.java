package com.abc.process.mining.journey.config;

import com.couchbase.client.core.env.TimeoutConfig;
import com.couchbase.client.java.*;
import com.couchbase.client.java.Scope;
import com.couchbase.client.java.env.ClusterEnvironment;
import com.couchbase.client.java.kv.ExistsOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.*;

import java.time.Duration;

/**
 * Couchbase configuration class for initializing and exposing
 * Couchbase {@link Cluster}, {@link Bucket}, {@link Scope}, and {@link com.couchbase.client.java.Collection} beans.
 *
 * <p>Ensures collection readiness by probing with {@code exists()} to prevent
 * {@code UNKNOWN_COLLECTION} and {@code KV_COLLECTION_OUTDATED} errors.</p>
 */
@Configuration
public class CouchbaseConfig {

    private static final Logger log = LoggerFactory.getLogger(CouchbaseConfig.class);
    /** Couchbase connection string (e.g., couchbase://localhost). */
    @Value("${stitch.couchbase.connectionString}")
    private String conn;

    /** Couchbase username. */
    @Value("${stitch.couchbase.username}")
    private String user;

    /** Couchbase password. */
    @Value("${stitch.couchbase.password}")
    private String pass;

    /** Target bucket name. */
    @Value("${stitch.couchbase.bucket}")
    private String bucketName;

    /** Scope name inside the bucket. */
    @Value("${stitch.couchbase.scope}")
    private String scopeName;

    /** Collection name for correlation key maps. */
    @Value("${stitch.couchbase.ckmapsCollection}")
    private String ckmapsColName;

    /** Collection name for journeys. */
    @Value("${stitch.couchbase.journeysCollection}")
    private String journeysColName;

    /**
     * Provides a Couchbase {@link Cluster} bean with custom timeouts.
     *
     * @return a connected {@link Cluster}
     */
    @Bean(destroyMethod = "disconnect")
    public Cluster cluster() {
        log.info("Couchbase Cluster initializing...");
        ClusterEnvironment env = ClusterEnvironment.builder()
                .timeoutConfig(TimeoutConfig.kvTimeout(Duration.ofSeconds(3)))
                .build();
        return Cluster.connect(conn, ClusterOptions.clusterOptions(user, pass).environment(env));
    }

    /**
     * Provides the target {@link Bucket}, waiting until it is ready.
     *
     * @param cluster the Couchbase cluster
     * @return ready {@link Bucket}
     */
    @Bean
    public Bucket bucket(Cluster cluster) {
        log.info("Couchbase bucket initializing...");
        Bucket bucket = cluster.bucket(bucketName);
        bucket.waitUntilReady(Duration.ofSeconds(10));
        return bucket;
    }

    /**
     * Provides the configured {@link Scope}.
     *
     * @param bucket the Couchbase bucket
     * @return ready {@link Scope}
     */
    @Bean
    public Scope scope(Bucket bucket) {
        log.info("Couchbase scope initializing...");
        return bucket.scope(scopeName);
    }

    /**
     * Provides the {@code ckmaps} collection.
     *
     * @param scope target scope
     * @return ready collection
     */
    @Bean(name = "ckmaps")
    public com.couchbase.client.java.Collection ckmaps(Scope scope) {
        log.info("Couchbase collection correlation key mapping initializing...");
        com.couchbase.client.java.Collection col = scope.collection(ckmapsColName);
        waitForCollection(col);
        return col;
    }

    /**
     * Provides the {@code journeys} collection.
     *
     * @param scope target scope
     * @return ready collection
     */
    @Bean(name = "journeys")
    public com.couchbase.client.java.Collection journeys(Scope scope) {
        log.info("Couchbase collection journeys initializing...");
        com.couchbase.client.java.Collection col = scope.collection(journeysColName);
        waitForCollection(col);
        return col;
    }

    /**
     * Waits until a Couchbase collection responds to {@code exists()} probe,
     * retrying until deadline or throwing an exception.
     *
     * @param col the Couchbase collection
     */
    private void waitForCollection(com.couchbase.client.java.Collection col) {
        long deadline = System.currentTimeMillis() + 15000;
        while (System.currentTimeMillis() < deadline) {
            try {
                col.exists("manifest-ping", ExistsOptions.existsOptions().timeout(Duration.ofMillis(300)));
                return;
            } catch (Exception ignore) {
                try { Thread.sleep(200); } catch (InterruptedException ie) { Thread.currentThread().interrupt(); }
            }
        }
        throw new IllegalStateException("Collection not ready: " + col);
    }
}