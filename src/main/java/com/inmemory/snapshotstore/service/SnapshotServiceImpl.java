package com.inmemory.snapshotstore.service;

import com.inmemory.snapshotstore.api.SnapshotService;
import com.inmemory.snapshotstore.core.batch.BatchState;
import com.inmemory.snapshotstore.core.policy.BackoffPolicy;
import com.inmemory.snapshotstore.core.shard.HotShardManager;
import com.inmemory.snapshotstore.core.shard.ShardSnapshotPartitioner;
import com.inmemory.snapshotstore.core.shard.ShardStateBuilderService;
import com.inmemory.snapshotstore.core.shard.ShardStateManager;
import com.inmemory.snapshotstore.core.snapshot.SnapshotCommitCoordinator;
import com.inmemory.snapshotstore.core.snapshot.SnapshotVersionPublisher;
import com.inmemory.snapshotstore.model.Snapshot;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * SnapshotServiceImpl
 *
 * <p><b>Why this class exists:</b>
 * This is the in-JVM facade used by producers (publishers) and consumers (subscribers).
 * It exposes a small, deliberate API for beginning batches, uploading chunked snapshots,
 * finalizing (commit/abort) batches, and reading the latest committed snapshot for an entity.
 *
 * <p><b>What it does:</b>
 * - Provides per-batch staging (tokenized) via {@link BatchState}. Publishers upload chunks to batches. <br>
 * - On commit, partitions staged snapshots by shard and coordinates a multi-shard commit using
 *   {@link SnapshotCommitCoordinator}. The commit produces an atomic, monotonic published version. <br>
 * - Keeps a retention window and triggers GC of old versions via {@link ShardStateManager}. <br>
 * - Serves low-latency reads using the shard manager's versioned maps; readers never see uncommitted data.
 *
 * <p><b>How it guarantees atomicity & visibility:</b>
 * - Staged snapshots are tokenized and only become visible after a successful publishing CAS. <br>
 * - The commit coordinator installs per-shard candidate maps, then performs a single CAS on the
 *   committed version. Only on CAS success do readers observe the new version. <br>
 * - If CAS fails, candidate maps are removed (no partial visibility). If contention persists, a
 *   lock-based fallback ensures progress.
 *
 * <p><b>Concurrency & performance notes:</b>
 * - The class is thread-safe: uses concurrent maps and delegates fine-grained control to shard-level components. <br>
 * - Keep shardCount as power-of-two for fast bitmask in partitioner. <br>
 * - retainedVersionCount is measured in published version numbers (tune to balance memory vs ability to read older versions).</p>
 */
@SuppressWarnings("FieldCanBeLocal")
public final class SnapshotServiceImpl implements SnapshotService {

    private static final Logger log = LoggerFactory.getLogger(SnapshotServiceImpl.class);

    // Configuration
    /** number of shards used to partition entity space (prefer power-of-two). */
    private final int shardCount;

    /**
     * Number of published versions to retain per shard (older versions are removed by GC).
     * Tune for memory vs ability to serve older reads.
     */
    private final int retainedVersionCount;

    // Active batches & staging
    /**
     * Active, in-progress batches keyed by UUID token. Thread-safe concurrent map.
     * Each BatchState contains token -> snapshot staging and lifecycle state.
     */
    private final ConcurrentMap<UUID, BatchState> activeBatches = new ConcurrentHashMap<>();

    // Shard-level collaborators
    /** Manager for per-shard versioned immutable maps. Responsible for reads and candidate installs. */
    private final ShardStateManager shardStateManager;

    /** Manages detection of hot shards and provides lock-based fallback publish. */
    private final HotShardManager hotShardManager;

    /** Backoff policy used by commit coordinator for retrying CAS attempts. */
    private final BackoffPolicy backoffPolicy;


    // Versioning & coordination
    /** Monotonic counter that issues candidate version numbers for commit attempts. */
    private final AtomicLong candidateVersionCounter = new AtomicLong(0L);

    /** Highest visible committed version (read by subscribers). */
    private final AtomicLong committedVersion = new AtomicLong(0L);


    // Higher-level components
    /** Partition incoming snapshots into per-shard buckets. */
    private final ShardSnapshotPartitioner shardPartitioner;

    /** Builds per-shard merged maps and installs candidate maps (parallel/sequential). */
    private final ShardStateBuilderService shardStateBuilder;

    /** Encapsulates CAS publish logic for the committed version. */
    private final SnapshotVersionPublisher versionPublisher;

    /** Coordinates multi-shard commits with retries, backoff and fallback. */
    private final SnapshotCommitCoordinator commitCoordinator;


    // Constructors

    public SnapshotServiceImpl(int shardCount, int retainedVersionCount) {
        this(shardCount, retainedVersionCount, 10,
                1_000_000L, 50_000_000L,
                50L, 2000L);
    }

    /**
     * Primary constructor with tunables for testing and production trade-offs.
     * These tunables properties can be picked from application.properties or
     *  external properties file. I have not used it for simplicity.
     *
     * @param shardCount number of shards (must be >=1; prefer power-of-two)
     * @param retainedVersionCount how many published versions to keep per shard
     * @param maxRetries optimistic CAS retry attempts before giving up / fallback
     * @param baseBackoff base backoff (nanos) for first retry
     * @param maxBackoff cap for backoff (nanos)
     * @param hotThreshold consecutive CAS failures threshold to mark a shard hot
     * @param cooldownMs duration (ms) for which a shard remains considered hot
     */
    public SnapshotServiceImpl(int shardCount,
                               int retainedVersionCount,
                               int maxRetries,
                               long baseBackoff,
                               long maxBackoff,
                               long hotThreshold,
                               long cooldownMs) {

        if (shardCount < 1) throw new IllegalArgumentException("shardCount must be >= 1");
        if (retainedVersionCount < 0) throw new IllegalArgumentException("retainedVersionCount must be >= 0");

        this.shardCount = shardCount;
        this.retainedVersionCount = retainedVersionCount;

        // Core shard storage and helpers
        this.shardStateManager = new ShardStateManager(shardCount);
        this.hotShardManager = new HotShardManager(hotThreshold, cooldownMs, shardCount);
        this.backoffPolicy = new BackoffPolicy(baseBackoff, maxBackoff);

        // Partitioning + builder + publisher + commit coordinator
        this.shardPartitioner = new ShardSnapshotPartitioner(shardCount);
        this.shardStateBuilder = new ShardStateBuilderService(shardStateManager);
        this.versionPublisher = new SnapshotVersionPublisher(committedVersion);
        this.commitCoordinator = new SnapshotCommitCoordinator(
                shardStateManager,
                shardStateBuilder,
                hotShardManager,
                backoffPolicy,
                candidateVersionCounter,
                versionPublisher,
                maxRetries
        );

        log.info("SnapshotServiceImpl initialized (shards={}, retainedVersionCount={})", shardCount, retainedVersionCount);
    }




    // Publisher API
    /**
     * Begin a new publishing batch and return its id.
     * Lifecycle: beginBatch() -> uploadChunk() *(0..N)* -> finalizeBatch(commit|abort).
     *
     * @return UUID representing the batch handle
     */
    @Override
    public UUID beginBatch() {
        UUID batchId = UUID.randomUUID();
        activeBatches.put(batchId, new BatchState());
        log.debug("beginBatch: created batch {}", batchId);
        return batchId;
    }

    /**
     * Upload a chunk of snapshots for a given batch.
     * Behaviour:
     *  - Throws IllegalArgumentException if batchId is unknown.
     *  - Empty chunk is a no-op.
     *  - Only accepts snapshots when the batch status is OPEN.

     * Thread-safety: offerAll on BatchState is non-blocking and safe for concurrent callers.
     *
     * @param batchId existing batch handle
     * @param chunk list of snapshots (bounded by publisher, recommended <= 1000)
     * @throws IllegalArgumentException when batchId is not found
     */
    @Override
    public void uploadChunk(UUID batchId, List<Snapshot> chunk) {
        Objects.requireNonNull(batchId, "batchId");
        Objects.requireNonNull(chunk, "chunk");

        BatchState batch = activeBatches.get(batchId);
        if (batch == null) {
            log.warn("uploadChunk: unknown batch {}", batchId);
            throw new IllegalArgumentException("Unknown batch");
        }

        if (chunk.isEmpty()) {
            // no-op - helps callers avoid extra branching
            log.debug("uploadChunk: empty chunk for batch {} - ignoring", batchId);
            return;
        }

        // Only accept when the batch is OPEN (idempotent safety if status changed concurrently)
        if (batch.getStatus() == BatchState.Status.OPEN) {
            batch.offerAll(chunk);
            log.debug("uploadChunk: accepted {} snapshots into batch {}", chunk.size(), batchId);
        } else {
            log.warn("uploadChunk: batch {} not OPEN (status={}) - ignoring upload", batchId, batch.getStatus());
        }
    }

    /**
     * Finalize a batch: either commit (true) or abort (false).

     * Commit path:
     *  - Snapshot the staging tokens (non-destructive)
     *  - Partition snapshots by shard
     *  - Delegate commit to SnapshotCommitCoordinator which installs candidates and publishes version atomically
     *  - GC old versions and remove committed tokens from staging

     * Abort path:
     *  - Attempt a status transition OPEN -> ABORTED and drop the batch

     * Idempotency: finalizeBatch should be safe to call multiple times (commit/abort transitions are attempted with CAS).
     *
     * @param batchId batch to finalize
     * @param commit true => commit, false => abort
     */
    @Override
    public void finalizeBatch(UUID batchId, boolean commit) {
        Objects.requireNonNull(batchId, "batchId");

        BatchState batchState = activeBatches.get(batchId);
        if (batchState == null) {
            log.debug("finalizeBatch: batch {} not found (already removed or unknown)", batchId);
            return;
        }

        // Abort path: attempt to mark ABORTED and remove the batch
        if (!commit) {
            if (batchState.trySetStatus(BatchState.Status.OPEN, BatchState.Status.ABORTED)) {
                activeBatches.remove(batchId);
                log.info("finalizeBatch: aborted batch {}", batchId);
            } else {
                log.warn("finalizeBatch: failed to abort batch {} (batchState={})", batchId, batchState.getStatus());
            }
            return;
        }

        // Commit path
        List<BatchState.TokenSnapshot> tokenSnapshots = batchState.peekAll();
        if (tokenSnapshots.isEmpty()) {
            // Nothing to commit, mark committed and remove
            batchState.trySetStatus(BatchState.Status.OPEN, BatchState.Status.COMMITTED);
            activeBatches.remove(batchId);
            log.info("finalizeBatch: committed empty batch {}", batchId);
            return;
        }

        // Partition by shard (produces per-shard map and ordered token list for cleanup)
        var grouped = shardPartitioner.group(tokenSnapshots);

        // Delegate commit coordination: returns the published version number
        long publishedVersion = commitCoordinator.commit(batchId, batchState, grouped.perShardSnapshots());

        // After successful publish, GC old versions according to retention policy
        // It can be tuned more, we can change type of Garbage collector to reduce GC pauses
        // Manage heap memory efficiently, buffer objects etc
        shardStateManager.gcOldVersions(publishedVersion, retainedVersionCount);

        // Remove committed tokens from staging (O(1) per token) and mark COMMITTED
        batchState.removeAllByTokens(grouped.orderedTokens());
        batchState.trySetStatus(BatchState.Status.OPEN, BatchState.Status.COMMITTED);
        activeBatches.remove(batchId);

        log.info("finalizeBatch: batch {} committed as version {} (tokensCommitted={})",
                batchId, publishedVersion, grouped.orderedTokens().size());
    }


    // Subscriber API
    /**
     * Return the latest committed snapshot for the given entityId (by timestamp), if present.
     *
     * Implementation notes:
     *  - Compute shard via hash bitmask (fast when shardCount is power-of-two). <br>
     *  - Query shard manager for the latest snapshot at the currently visible committed version.
     *
     * @param entityId entity identifier
     * @return Optional of latest Snapshot visible at the current committed version
     */
    @Override
    public Optional<Snapshot> getLatestSnapshot(String entityId) {
        Objects.requireNonNull(entityId, "entityId");

        // fast shard calculation using bitmask; keep consistent with partitioner
        int shardIndex = (entityId.hashCode() & 0x7fffffff) & (shardCount - 1);

        Optional<Snapshot> snap = shardStateManager.getLatestSnapshotAtVersion(shardIndex, committedVersion.get(), entityId);

        if (snap.isPresent()) {
            log.debug("getLatestSnapshot: hit entity={} shard={}", entityId, shardIndex);
        } else {
            log.debug("getLatestSnapshot: miss entity={} shard={}", entityId, shardIndex);
        }

        return snap;
    }
}
