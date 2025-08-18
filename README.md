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
