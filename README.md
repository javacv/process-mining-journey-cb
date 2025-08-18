# Stitcher — Kafka + Couchbase (2 Collections) — Java 21 / Spring Boot
# common logic
1. discovers existing CK→journey mappings,

2. chooses a winner (lexicographic min of candidate journey IDs, or new ULID),

3. claims CKs (updates ckmaps atomically),

4. merges loser journeys into the winner (updates winner + deactivates losers),

5. upserts the event into winner (idempotent by eventId),

6. commits (atomic: all-or-nothing).
   
**Goal**: Real-time stitching of events into journeys using only **two Couchbase collections**: `ckmaps` and `journeys`.
Designed for high concurrency, high read volume, fault tolerance, and horizontal scalability.

## Modules

- `ckmaps` — One document per CK, points to a `journeyId`, carries a short-lived lock for coordination.
- `journeys` — One document per journey, contains `cks`, `events`, summaries, and merge history.

## Quick Start

### 1) Prereqs
- Java 21, Maven 3.9+
- Kafka (local dev ok) and Couchbase Server (7.6+ recommended)

### 2) Configure
Edit `src/main/resources/application.yaml` for Kafka and Couchbase connection details.

### 3) Create bucket/scope/collections and indexes
Create:
- Bucket: `stitch`
- Scope: `app`
- Collections: `ckmaps`, `journeys`

Then run N1QL found in `scripts/n1ql/indexes.n1ql` from Query Workbench or CLI.

### 4) Build
```bash
mvn -q -DskipTests package
```

### 5) Run
```bash
java -jar target/stitcher-1.0.0.jar
```
It starts a Kafka consumer on the configured topic and applies lock-safe stitching.

### 6) Send sample events
You can publish the JSON lines in `sample/sample-events.json` to your Kafka topic.
(Or write a quick producer; keys should be the min-hash of the event CKs.)

## Javadoc
```bash
mvn javadoc:javadoc
open target/site/apidocs/index.html
```

## Testing
`JourneyMergerTest` contains unit tests for the pure merge logic, independent of Couchbase.
Run:
```bash
mvn -q test
```

## Notes
- All writes use `DurabilityLevel.MAJORITY`.
- Locks have short TTL; consumers retry with exponential backoff and jitter.
- Reads: point-lookup `ck::CK` → `journeyId` → `journey` + indexed N1QL for search and aggregations.


## Create scope and collections 
```
CREATE SCOPE `stitch`.`app`;
CREATE COLLECTION `stitch`.`app`.`ckmaps`;
CREATE COLLECTION `stitch`.`app`.`journeys`;
```
## Indexes (from the project)
```
CREATE PRIMARY INDEX IF NOT EXISTS ON `stitch`.`app`.`ckmaps`;
CREATE INDEX idx_ckmaps_ck ON `stitch`.`app`.`ckmaps`(ck);

CREATE PRIMARY INDEX IF NOT EXISTS ON `stitch`.`app`.`journeys`;
CREATE INDEX idx_journeys_cks_array ON `stitch`.`app`.`journeys`(DISTINCT ARRAY ck FOR ck IN cks END);
CREATE INDEX idx_journeys_time ON `stitch`.`app`.`journeys`(startTs, endTs);
CREATE INDEX idx_journeys_active ON `stitch`.`app`.`journeys`(active);
```


# Why Couchbase (vs Elasticsearch) for Journey Stitching 

Context: Real‑time journey stitching with heavy read/modify/write on small, related docs (CK → journey mapping + journey heads), frequent merges, and strict convergence under concurrency.

The Case for Couchbase

Built for OLTP, not just search. Couchbase is a distributed KV + JSON document store optimized for low‑latency read/modify/write. Elasticsearch excels at index-and-search and analytical reads, not as the primary transactional system of record.

Multi‑document ACID transactions. Journey merges touch multiple docs (e.g., many CKs + winner/loser journeys). Couchbase supports true transactions (SQL++/N1QL or SDK) across documents, ensuring atomic winner‑selection + CK repoint + event append. Elasticsearch lacks cross‑document ACID semantics.

CAS (Compare‑And‑Swap) & lightweight locking. Per-document CAS makes implementing deterministic winner selection and per‑CK locks straightforward and fast. In ES you rely on version conflicts and scripted retries without a true multi‑doc commit.

Sub‑document mutations (partial updates). Couchbase can update parts of a JSON (arrays, counters, fields) without rewriting the entire document. ES updates typically reindex the whole source, and nested arrays make conflicts and write amplification worse during merges.

Predictable low latency & read‑your‑writes. With durability levels and KV lookups, you get stable millisecond latencies for hot keys (CKs, journey heads). ES search visibility depends on refresh intervals; heavy indexing and scripts increase tail latency.

Hot‑key throughput. CK maps are tiny, extremely hot records. Couchbase KV operations (get/upsert/subdoc) handle this pattern efficiently without the overhead of inverted indexing.

TTL/expiry for ephemeral locks & state. Couchbase supports per‑document expiry natively—useful for CK locks, temporary merge flags, etc. ES requires custom fields + jobs or ILM—more operational glue.

Flexible query path. Besides KV by key, you can query with N1QL/SQL++ (ad-hoc validations, ops dashboards) with secondary indexes, without converting everything into search indices.

Operational fit. Clear separation of services (Data, Index, Query, Analytics), memory‑optimized buckets, and XDCR for DR make it practical as the stitching system of record. You can still stream to ES for search/visualization (CQRS pattern).

What This Means for Stitching

Winner selection + merge can be a single transaction that: (1) verifies/claims CKs, (2) updates the winner journey, (3) deactivates losers, and (4) repoints CKs—atomically.

Conflict strategy becomes CAS + transactions rather than ES-style “script & retry” loops under high contention.

Document growth control via subdoc updates (append event if not exists, upsert counters) avoids reindexing large nested arrays.

When Elasticsearch Still Shines

Full‑text search, aggregations, dashboards (Kibana/Lens), and exploratory analytics over large volumes of events.

Read‑heavy reporting and time‑series aggregations where the index-and-search engine is the right tool.

Bottom line: Use Couchbase as the transactional source of truth for journey stitching (locks, merges, CK maps, event appends). Mirror to Elasticsearch for search and analytics. This balances correctness + latency on writes with powerful read experiences.


## One-liner: For real-time, concurrent journey stitching, you need OLTP-grade atomicity and low-latency updates—Couchbase provides that; Elasticsearch doesn’t.
