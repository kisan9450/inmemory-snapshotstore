# In-Memory Snapshot Store (MVCC-Based)

A lightweight, high-performance, in-JVM snapshot store supporting **atomic batch commits**, **lock-free reads**, **timestamp-based conflict resolution**, and **optimistic concurrency control** with deterministic fallback.

Designed for extremely **low-latency read workloads**, **high-throughput writes**, and **simple operational behavior** — no external infrastructure or frameworks required.

---

## 📌 Table of Contents
1. [Overview](#-overview)
2. [Business Problem](#-business-problem)
3. [Design Goals](#-design-goals)
4. [Architecture](#-architecture)
5. [Data Model](#-data-model)
6. [Public API](#-public-api)
7. [Commit Flow (Detailed)](#-commit-flow-detailed)
8. [Performance & Trade-offs](#-performance--trade-offs)
9. [Tuning Parameters](#-tuning-parameters)
10. [Thread Safety](#-thread-safety)
11. [Build & Run](#-build--run)
12. [Code Examples](#-code-examples)
13. [Operational Notes](#-operational-notes)
14. [Testing Guidelines](#-testing-guidelines)
15. [Extensibility](#-extensibility)
16. [Project Layout](#-project-layout)
17. [How to Use the Snapshot Store](#how-to-use-the-snapshot-store)


---

## 🔍 Overview 
The in-memory snapshot store provides:
* **Atomic visibility** of committed batches
* **MVCC (Multi-Version Concurrency Control)** per shard
* **Lock-free reads** via `ConcurrentSkipListMap.floorEntry`
* **Optimistic writes** with automatic deterministic fallback
* **Timestamp-based conflict resolution** (Latest Timestamp Wins)
* **Per-shard concurrency scaling**
* **Fully in-JVM, Zero Dependencies** (beyond standard Java libs)

It is ideal for systems requiring: Fast "latest view" of state, large-scale ingestion, and high read:write ratios.

---

## 💼 Business Problem
Many applications need to ingest and expose the **latest entity state** quickly and atomically: Telemetry pipelines, real-time scoring engines, feature flag evaluation, leaderboards, and risk engines.

The challenge: **Support high write throughput without blocking reads, while ensuring atomic visibility of large batches.**

This store solves the challenge by using MVCC and CAS-based atomic version publishing.

---

## 🎯 Design Goals

| Goal | Implementation |
|:-----|:---------------|
| **Atomic batch commit** | Compare-and-set (CAS) version publish |
| **Zero reader blocking** | Immutable per-version maps, Skip-List lookup |
| **High write throughput** | Optimistic candidate installs (Virtual Threads) |
| **Graceful under contention** | Hot-shard fallback (Lock-based) |
| **Consistent merge semantics** | Timestamp-based conflict resolution |
| **Simplicity** | Pure in-JVM API, no external frameworks |

[//]: # (---)


## 🏛 Architecture
The system is designed as a high-throughput, in-JVM MVCC snapshot engine.
It guarantees atomic multi-shard commits, lock-free reads, optimistic write coordination, and timestamp-based conflict resolution.
Reads are always consistent because they target immutable versioned shard maps, and writers never block readers.

### 📘 Diagram links
- Architecture diagram : `./Architecture.mmd` — [View Architecture Diagram](./Architecture.mmd)
- UML class diagram : `./ClassDiagram.mmd` — [View Class Diagram](./ClassDiagram.mmd)

```text
SnapshotServiceImpl
├── BatchState (tokenized staging)
├── ShardSnapshotPartitioner
├── SnapshotCommitCoordinator
│ ├── ShardStateBuilderService
│ ├── SnapshotVersionPublisher (CAS)
│ ├── HotShardManager (fallback)
│ └── BackoffPolicy
└── ShardStateManager (versioned immutable maps)
```


---

### 🧩 Responsibilities (What Each Class / Component Does)

| Component (class/package) | Responsibility / Notes |
|---|---|
| **SnapshotServiceImpl** (`com.inmemory.snapshotstore.service`) | **Public façade**. Manages batch lifecycle (`beginBatch`, `uploadChunk`, `finalizeBatch`) and read API (`getLatestSnapshot`). Maintains `activeBatches` (tokenized staging), constructs and composes shard-level collaborators, triggers commit coordination, and runs retention GC. Designed for minimal locking — most coordination delegated to shard components. |
| **BatchState** (`core.batch.BatchState`) | **Per-batch staging**. Tokenizes each snapshot with a UUID token, preserves insertion order via `ConcurrentLinkedQueue<UUID>`, maps token→snapshot via `ConcurrentHashMap`. Supports `peekAll()` (non-destructive ordered view), `removeAllByTokens()` (O(1) removals), `compact()` (best-effort tombstone cleanup), and an atomic lifecycle status (`OPEN/COMMITTED/ABORTED`). Enables safe concurrent uploads. |
| **ShardSnapshotPartitioner** (`core.shard.ShardSnapshotPartitioner`) | **Partition logic**: computes shard for a snapshot using `hash(entityId) & (shardCount-1)` and groups tokenized snapshots into `Map<shardIndex, List<Snapshot>>` plus ordered token list (for cleanup). Keeps partitioning deterministic and fast (bitmasking for power-of-two shardCount). |
| **SnapshotCommitCoordinator** (`core.snapshot.SnapshotCommitCoordinator`) | **Commit orchestration**. Coordinates the multi-step commit: 1) generate candidateVersion, 2) install per-shard candidate maps (parallel or sequential), 3) CAS publish `base → candidate`, 4) on repeated CAS failures consult `HotShardManager` for fallback publish. Implements retry/backoff logic and ensures candidate cleanups on failure. |
| **ShardStateBuilderService** (`core.shard.ShardStateBuilderService`) | **Builder/installer** responsible for building merged per-shard immutable maps (merge by timestamp) and installing candidate maps. Supports both `installSequential` and `installParallel` (uses `StructuredTaskScope` / virtual threads) to maximize parallelism for multi-shard commits. |
| **SnapshotVersionPublisher** (`core.snapshot.SnapshotVersionPublisher`) | **CAS publish helper** encapsulating the committed version `AtomicLong`. Provides `tryPublish(base, candidate)` (compareAndSet) and `current()` accessors. Central single point of visibility control for readers. |
| **HotShardManager** (`core.shard.HotShardManager`) | **Hot-shard detector & fallback**. Tracks per-shard CAS failure counters, marks shards "hot" when failure threshold exceeded, enforces cooldown windows, and implements `fallbackPublish` which acquires per-shard `ReentrantLock`s in ascending order to safely apply locked publishes and atomically set committed version. Ensures progress under contention. |
| **BackoffPolicy** (`core.policy.BackoffPolicy`) | **Retry policy** implementing exponential backoff with jitter (bounded cap). Immutable and thread-safe. Used by the commit coordinator to reduce thrashing during CAS contention. |
| **ShardStateManager** (`core.shard.ShardStateManager`) | **Version manager**: an array of `ConcurrentSkipListMap<Long, Map<String, Snapshot>>` — one skip-list per shard that maps version → immutable map(entityId→Snapshot). Supports: `buildMergedMapForShard`, `putCandidateMap`, `installCandidateMaps`, `removeCandidateMaps`, `applyLockedPublish`, `getLatestSnapshotAtVersion` (floorEntry + lookup), and `gcOldVersions` (headMap trimming). Design favors read speed at cost of memory (full map per version). |
| **Snapshot (model)** (`model.Snapshot`) | **Data container**: `entityId`, `timestamp` (Instant), `data` (JsonNode). `timestamp` is the authoritative field for intra-entity ordering; the merge/resolve logic uses timestamp to pick the winning snapshot. |

---

### 🔄 Read & Write Flows (concise)

**Read flow (lock-free)**:
1. Compute shard index from `entityId`.
2. `floorEntry(committedVersion)` on shard's skip-list.
3. `ImmutableMap.get(entityId)` — O(1) lookup.

**Write flow (optimistic then fallback)**:
1. Stage snapshots in `BatchState`.
2. Partition by shard.
3. Build merged maps for each shard (merge by timestamp).
4. Install candidate maps under `candidateVersion`.
5. Attempt CAS publish (`base -> candidate`).
    - On success: version visible atomically; reset hot counters; GC old versions.
    - On failure: remove candidate maps, backoff, retry; if repeated failures mark shards hot and call fallback.
6. Fallback: acquire per-shard locks (ascending), apply locked publish via `ShardStateManager.applyLockedPublish`, atomically set committed version, mark batch committed.

---

### ✅ Design Trade-offs & Rationale

- **Immutable full maps per version** → extremely fast reads, simple semantics; memory-heavy for large datasets.
- **Optimistic CAS path** → high throughput under low contention; deterministic locked fallback ensures progress under heavy contention.
- **Tokenized staging** → O(1) remove semantics and ordered iteration for batch cleanup without traversing large collections.
- **Per-shard structures** → horizontal concurrency and easier GC per shard.

---

### 📌 Where to look in repository

- `src/main/java/com/inmemory/snapshotstore/service/SnapshotServiceImpl.java`
- `src/main/java/com/inmemory/snapshotstore/core/batch/BatchState.java`
- `src/main/java/com/inmemory/snapshotstore/core/shard/ShardSnapshotPartitioner.java`
- `src/main/java/com/inmemory/snapshotstore/core/snapshot/SnapshotCommitCoordinator.java`
- `src/main/java/com/inmemory/snapshotstore/core/shard/ShardStateBuilderService.java`
- `src/main/java/com/inmemory/snapshotstore/core/snapshot/SnapshotVersionPublisher.java`
- `src/main/java/com/inmemory/snapshotstore/core/shard/HotShardManager.java`
- `src/main/java/com/inmemory/snapshotstore/core/policy/BackoffPolicy.java`
- `src/main/java/com/inmemory/snapshotstore/core/shard/ShardStateManager.java`
- `src/main/java/com/inmemory/snapshotstore/model/Snapshot.java`

---






**Reads are O(log V) + O(1)** where V is version count (bounded by retainedVersionCount).  
**Writes scale with shardCount.**





## Data Model
```text
entityId  : String
timestamp : Instant     # merge winner by recency
data      : JsonNode    # arbitrary payload (no schema)
```

## Batch Lifecycle

* beginBatch → uploadChunk* → finalizeBatch(commit|abort)
* Uploads are tokenized.
* Readers never see uncommitted tokens
* finalizeBatch(commit) performs atomic publish


##  🧩 Public API

#### SnapshotPublisher
```text
UUID beginBatch();
void uploadChunk(UUID batchId, List<Snapshot> chunk);
void finalizeBatch(UUID batchId, boolean commit);
```

#### SnapshotSubscriber
```text
Optional<Snapshot> getLatestSnapshot(String entityId);
```

#### SnapshotService extends both:
```text
public interface SnapshotService extends SnapshotPublisher, SnapshotSubscriber {}
```


## ⚙️ Commit Flow (Detailed)

###  1. Tokenized Staging (BatchState)

* Every snapshot gets a UUID "token"
* Queue ensures ordering
* Map ensures O(1) remove-by-token
* Non-destructive peek produces token+snapshot

### 2. Partition Snapshots by Shard
ShardSnapshotPartitioner groups tokens by hash(entityId).

### 3. Candidate Install (Optimistic)
ShardStateBuilderService:
* Builds immutable merged maps
* Installs them under candidateVersion
* Uses virtual threads for parallelism

If install fails → cleanup and backoff.

### 4. Publish (CAS)

SnapshotVersionPublisher.tryPublish(base, candidate)
* If succeed → visible globally.
* If fail → cleanup and retry.

### 5. Hot-Shard Fallback

After repeated CAS failures:
* Acquire ordered ReentrantLocks
* Apply locked publish
* Mark version committed

### 6. GC Old Versions
```text
ShardStateManager.gcOldVersions(publishedVersion, retainedVersionCount)
```
Bound memory by retaining only recent versions.



## ⚡ Performance & Trade-offs
### Strengths
* Near-zero read latency
* Highly concurrent writes
* No blocking between writers and readers
* Deterministic fallback ensures forward progress
* Zero external dependencies

### Trade-offs
* Stores full maps per version → higher memory use
* Not distributed → single JVM only
* Timestamp-based merge requires producer clocks to be reasonably correct


## 🔧 Tuning Parameters
| Parameter                   | Usage                                               |
| --------------------------- | --------------------------------------------------- |
| `shardCount`                | number of logical shards (power-of-two recommended) |
| `retainedVersionCount`           | versions to keep (trade memory vs history)          |
| `maxRetries`                | optimistic CAS retries before fallback              |
| `baseBackoff`, `maxBackoff` | exponential backoff for CAS failures                |
| `hotThreshold`              | CAS failures before shard is “hot”                  |
| `cooldownMs`                | duration a shard remains hot                        |


## 🧵 Thread Safety
* Reads entirely lock-free
* Writes mostly lock-free (CAS)
* Fallback publish acquires shard locks in sorted order → deadlock-free
* Snapshot maps are immutable, safe for any number of readers
* Batch staging supports concurrent uploader


## ▶️ Build & Run
### Build (Gradle)
```text
./gradlew clean build
```

### Run Demo
```text
java -cp build/libs/snapshotstore.jar com.inmemory.snapshotstore.SnapshotStoreDemo
```

### Run Tests
```text
./gradlew test
```


## 🧪 Code Examples
### Commit a simple batch
```text
SnapshotService svc = new SnapshotServiceImpl(64, 4);

UUID batch = svc.beginBatch();

svc.uploadChunk(batch, List.of(
new Snapshot("user1", Instant.now(), json),
new Snapshot("user2", Instant.now(), json)
));

svc.finalizeBatch(batch, true);

Optional<Snapshot> s = svc.getLatestSnapshot("user1");
```

### Abort a batch
```text
UUID id = svc.beginBatch();
svc.uploadChunk(id, List.of(snap));
svc.finalizeBatch(id, false); // abort
```



### Concurrent commit + read flows
See: SnapshotStoreDemo.java (included in repo)


## 🛠 Operational Notes
### Symptoms & fixes
| Symptom           | Likely Cause          | Fix                                        |
| ----------------- | --------------------- | ------------------------------------------ |
| High memory usage | Large retainedVersionCount | Reduce retainedVersionCount                     |
| Many CAS failures | Contention on shards  | Increase shardCount or adjust hotThreshold |
| Slow writes       | Very large batches    | Chunk snapshots <= 1000                    |




## Logging levels
* INFO → high-level lifecycle
* DEBUG → commit/install GC messages
* TRACE → per-shard verbose info


## 🧪 Testing Guidelines
### Batch begin/upload/finalize
* Timestamp conflict resolution
* Empty batch commit
* Abort semantics
* Out-of-order API calls
* GC trimming
* Fallback path correctness

### Concurrency Tests
* Concurrent upload to same batch
* Concurrent commits with overlapped entityIds
* Multi-thread read while committing


## 🚀 Extensibility
#### Future enhancements (optional):
* Persistent version store via ChronicleMap or RocksDB
* Distributed multi-node publish coordinator
* Append-only WAL + snapshot compaction
* Metrics integration (Micrometer)
* Time-based retention in addition to version-based

## 📂 Project Layout

```text
src/main/java/
  com.inmemory.snapshotstore/
    SnapshotStoreDemo.java
  com.inmemory.snapshotstore.api/
    SnapshotService.java
    publisher/
      SnapshotPublisher.java
    subscriber/
      SnapshotSubscriber.java
  com.inmemory.snapshotstore.service/
    SnapshotServiceImpl.java
  com.inmemory.snapshotstore.core.batch/
    BatchState.java
  com.inmemory.snapshotstore.core.policy/
    BackoffPolicy.java
  com.inmemory.snapshotstore.core.shard/
    ShardStateManager.java
    HotShardManager.java
    ShardStateBuilderService.java
    ShardSnapshotPartitioner.java
  com.inmemory.snapshotstore.core.snapshot/
    SnapshotCommitCoordinator.java
    SnapshotVersionPublisher.java
  com.inmemory.snapshotstore.model/
    Snapshot.java
```


## How to Use the Snapshot Store
This library is intentionally framework-free, dependency-light, and easy to embed inside any Java 21 OR higher application or microservice.

Below are the supported integration patterns.

### Option A — Build locally and include JAR
```text
./gradlew clean build
```

The JAR will be at:
```text
build/libs/snapshotstore.jar
```
Then include it manually in your project’s classpath.


### Option B — Add as a local Gradle dependency

If your folder structure is:

```text
my-app/
  build.gradle
snapshotstore/
  build.gradle
```
Add to my-app/build.gradle:
```text
implementation project(":snapshotstore")
```

### Option C — Publish to your internal Nexus/Artifactory

If you want your whole company to use it:

```text
publishing {
    publications {
        mavenJava(MavenPublication) {
            from components.java
        }
    }
}
```

### 🚀 2. Instantiate the SnapshotService

In your application/service:
```text
int shardCount = 64;          // Power-of-two recommended
int retentionWindow = 8;      // Number of versions to keep

SnapshotService snapshots = new SnapshotServiceImpl(shardCount, retentionWindow);

```

You now have a complete in-JVM MVCC snapshot engine.


### 📤 3. Writing Data (Producers)

Publishing a batch uses three simple steps:

#### (1) Begin the batch
```text
UUID batch = snapshots.beginBatch();
```


#### (2) Upload snapshots (any number of chunks)
```text
snapshots.uploadChunk(batch, List.of(
    new Snapshot("user123", Instant.now(), json1),
    new Snapshot("user456", Instant.now(), json2)
));
```

You may upload:
* from one thread
* or concurrently from many threads
* in multiple chunks
* with any chunk size (typically ≤ 1000)

The data is staged privately, invisible to readers.

#### (3) Commit (or abort)
```text
snapshots.finalizeBatch(batch, true);  // commit

// OR

snapshots.finalizeBatch(batch, false); // abort
```
Commit publishes the batch atomically as a new version.
Abort drops the staging area; readers never see it.

#### 📥 4. Reading Data (Consumers)
```text
Optional<Snapshot> s = snapshots.getLatestSnapshot("user123");

s.ifPresent(v -> {
    System.out.println("Entity: " + v.entityId());
    System.out.println("Timestamp: " + v.timestamp());
    System.out.println("Payload: " + v.data());
});
```
Reads are:
* lock-free
* multi-thread safe
* consistent, because they always look at the committed version



### 🧭 5. Common Usage Patterns
#### Pattern A — Microservice stores latest state

In any stateless or stateful service:
```text
class ScoringEngine {
    private final SnapshotService stateView = new SnapshotServiceImpl(64, 8);

    void consumeEvents(List<Event> events) {
        UUID batch = stateView.beginBatch();
        List<Snapshot> snaps = events.stream()
            .map(ev -> new Snapshot(ev.id(), ev.ts(), ev.toJson()))
            .toList();
        stateView.uploadChunk(batch, snaps);
        stateView.finalizeBatch(batch, true);
    }

    Snapshot latest(String entityId) {
        return stateView.getLatestSnapshot(entityId).orElse(null);
    }
}
```

#### Pattern B — Ingestion pipeline (Kafka / Pulsar / Kinesis)
Consume messages → group by batch → publish snapshots.
Readers use consistent latest state for downstream computation.

#### Pattern C — In-memory “latest view” cache
Many systems need the most recent state without DB round trips.
SnapshotStore acts as a high-speed in-memory MVCC cache.



### 🔗 6. Threading & Performance Best Practices
| Goal                        | Recommendation                       |
| --------------------------- | ------------------------------------ |
| High read throughput        | increase `shardCount` (64–256)       |
| Low memory usage            | lower `retentionWindow` (4–8)        |
| Heavy producer concurrency  | keep chunk sizes ≤ 1000              |
| Hot shards under contention | rely on built-in fallback publishing |

All producers and consumers can safely run in parallel, with strict consistency.


### 🚀 7. Where SnapshotStore Fits in Real Systems

This library is ideal for:
* Real-time scoring engines
* Telemetry ingestion & real-time metrics pipelines
* Feature-flags / rule evaluation
* Leaderboards
* Gaming state engines
* Risk-calculation engines
* Local ML feature-store caching

It becomes the “latest view engine” inside any JVM service.


### 🧷 9. When Not to Use It
Avoid using SnapshotStore if you need:
* Durability (no persistent storage)
* Distributed replication / clustering
* Massive history retention
* Multi-node cross-process transactions

This engine is designed for single-JVM, ultra-fast MVCC, not distributed consensus.





