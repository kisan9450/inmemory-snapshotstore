package com.inmemory.snapshotstore.core.snapshot;

import com.inmemory.snapshotstore.core.batch.BatchState;
import com.inmemory.snapshotstore.core.policy.BackoffPolicy;
import com.inmemory.snapshotstore.core.shard.HotShardManager;
import com.inmemory.snapshotstore.core.shard.ShardStateBuilderService;
import com.inmemory.snapshotstore.core.shard.ShardStateManager;
import com.inmemory.snapshotstore.model.Snapshot;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

/**
 * SnapshotCommitCoordinator
 *
 * <p><b>Why this class exists:</b>
 * Coordinates the multistep commit process for batches that touch multiple shards.
 * It implements an optimistic fast-path (parallel candidate installs + CAS publish)
 * and a deterministic fallback (lock-based publish) if contention is detected.</p>
 *
 * <p><b>What it does:</b>
 * <ul>
 *   <li>Generates monotonic candidate versions for each attempt.</li>
 *   <li>Installs per-shard candidate maps either in parallel or sequentially.</li>
 *   <li>Attempts to atomically publish visibility via a CAS on the committed version.</li>
 *   <li>On repeated CAS contention, detects hot shards and uses a locked fallback publish.</li>
 *   <li>Applies retry/backoff policy and bounds optimistic attempts by {@code maxRetries}.</li>
 * </ul></p>
 *
 * <p><b>How it guarantees correctness:</b></p>
 * <ul>
 *     <li>Candidate maps installed for a candidateVersion are always removed when CAS fails,
 *         preventing memory leaks or stale data exposure.</li>
 *     <li>Readers see strictly consistent state because visibility is controlled by a single
 *         committedVersion CAS operation.</li>
 *     <li>No reader can ever observe a partially committed batch because partial installations
 *         are never made visible.</li>
 * </ul>
 */
@SuppressWarnings("ClassCanBeRecord")
public final class SnapshotCommitCoordinator {

    private static final Logger log = LoggerFactory.getLogger(SnapshotCommitCoordinator.class);

    /** Maintains all shard versioned maps; responsible for candidate installation & rollback. */
    private final ShardStateManager shardStateManager;

    /** Builds merged per-shard maps and installs them in either parallel or sequential mode. */
    private final ShardStateBuilderService shardStateBuilder;

    /** Detects hot shards when there is prolonged CAS contention and provides fallback path. */
    private final HotShardManager hotShardManager;

    /** Computes exponential backoff durations for retry attempts. */
    private final BackoffPolicy retryBackoffPolicy;

    // Versioning controls
    /** Allocates strictly increasing candidate versions for each commit attempt. */
    private final AtomicLong candidateVersionCounter;

    /** Performs the CAS publish and represents the globally visible committed version. */
    private final SnapshotVersionPublisher committedVersionPublisher;

    // Retry Config
    /** Maximum number of optimistic retries before fallback or failure. Guaranteed >= 1. */
    private final int maxRetries;

    /**
     * Creates an instance of SnapshotCommitCoordinator.
     */
    public SnapshotCommitCoordinator(ShardStateManager shardStateManager,
                                     ShardStateBuilderService shardStateBuilder,
                                     HotShardManager hotShardManager,
                                     BackoffPolicy retryBackoffPolicy,
                                     AtomicLong candidateVersionCounter,
                                     SnapshotVersionPublisher committedVersionPublisher,
                                     int maxRetries) {

        this.shardStateManager = Objects.requireNonNull(shardStateManager, "shardStateManager");
        this.shardStateBuilder = Objects.requireNonNull(shardStateBuilder, "shardStateBuilder");
        this.hotShardManager = Objects.requireNonNull(hotShardManager, "hotShardManager");
        this.retryBackoffPolicy = Objects.requireNonNull(retryBackoffPolicy, "retryBackoffPolicy");
        this.candidateVersionCounter = Objects.requireNonNull(candidateVersionCounter, "candidateVersionCounter");
        this.committedVersionPublisher = Objects.requireNonNull(committedVersionPublisher, "committedVersionPublisher");
        this.maxRetries = Math.max(1, maxRetries);
    }

    /**
     * Commit a batch of snapshots spanning one or more shards.
     *
     * <p><b>High-level commit flow:</b></p>
     * <ol>
     *     <li>Capture the current committed version.</li>
     *     <li>Generate a new candidate version.</li>
     *     <li>Install per-shard candidate maps (parallel or sequential).</li>
     *     <li>Attempt CAS publish.</li>
     *     <li>If CAS fails → cleanup candidate maps.</li>
     *     <li>If repeated failures → hot shard fallback.</li>
     *     <li>If still failing → retry with exponential backoff.</li>
     * </ol>
     *
     * <p><b>Atomicity guarantee:</b><br>
     * Either the entire batch becomes visible as one version, or none of it does.</p>
     *
     * @param batchId identifier for the batch (used for logging and fallback)
     * @param state BatchState containing staged snapshots for this batch
     * @param perShard mapping of shardIndex -> list of snapshots to apply
     * @return the published version number
     * @throws RuntimeException if install repeatedly fails or max retries exceeded
     */
    public long commit(UUID batchId,
                       BatchState state,
                       Map<Integer, List<Snapshot>> perShard) {

        Objects.requireNonNull(batchId, "batchId");
        Objects.requireNonNull(state, "state");
        Objects.requireNonNull(perShard, "perShard");

        int attempt = 0;
        boolean parallelInstall = perShard.size() > 1;  // parallel|sequential snapshot placing on different shards

        while (true) {
            attempt++;

            // -------------------------------------------------------------
            // Step 1: Prepare base committed version and a new candidateVersion
            // -------------------------------------------------------------
            long baseCommittedVersion = committedVersionPublisher.current();
            long candidateVersion = candidateVersionCounter.incrementAndGet();

            log.debug(
                    "commit:start batch={} attempt={} baseCommitted={} candidateVersion={} shardCount={}",
                    batchId, attempt, baseCommittedVersion, candidateVersion, perShard.size()
            );

            // -------------------------------------------------------------
            // Step 2: Install candidate maps
            // -------------------------------------------------------------
            try {
                if (parallelInstall) {
                    shardStateBuilder.installParallel(candidateVersion, perShard, baseCommittedVersion);
                } else {
                    shardStateBuilder.installSequential(candidateVersion, perShard, baseCommittedVersion);
                }
            } catch (Throwable installError) {

                // Cleanup on failed candidate install
                shardStateManager.removeCandidateMaps(candidateVersion, perShard);

                log.warn("commit: candidate install failed batch={} version={} attempt={}",
                        batchId, candidateVersion, attempt, installError);

                if (attempt >= maxRetries) {
                    log.error("commit: install failed after maxRetries={} batch={}", maxRetries, batchId);
                    throw new RuntimeException("Candidate install failed", installError);
                }

                long backoffDelay = retryBackoffPolicy.computeBackoffNanos(attempt);
                log.debug("commit: backing off {}ns before retrying install (batch={} attempt={})",
                        backoffDelay, batchId, attempt);

                LockSupport.parkNanos(backoffDelay);
                continue;
            }

            // -------------------------------------------------------------
            // Step 3: Attempt CAS publish to make candidateVersion visible
            // -------------------------------------------------------------
            boolean success = committedVersionPublisher.tryPublish(baseCommittedVersion, candidateVersion);

            if (success) {
                hotShardManager.resetShards(perShard.keySet());
                log.info(
                        "commit: successfully published batch={} as version={} attempt={}",
                        batchId, candidateVersion, attempt
                );
                return candidateVersion;
            }

            // CAS failed → candidate is invalid → cleanup
            shardStateManager.removeCandidateMaps(candidateVersion, perShard);

            log.debug(
                    "commit: CAS publish failed batch={} candidateVersion={} attempt={}",
                    batchId, candidateVersion, attempt
            );

            // -------------------------------------------------------------
            // Step 4: Detect hot shard & fallback path
            // -------------------------------------------------------------
            boolean hotShardDetected = hotShardManager.recordFailuresAndCheckHot(perShard.keySet());

            if (hotShardDetected) {
                log.warn("commit: hot shard fallback triggered for batch={} attempt={}", batchId, attempt);

                return hotShardManager.fallbackPublish(
                        batchId,
                        state,
                        perShard,
                        shardStateManager,
                        candidateVersionCounter,
                        new AtomicLong(committedVersionPublisher.current())
                );
            }

            // -------------------------------------------------------------
            // Step 5: Retry with backoff or give up
            // -------------------------------------------------------------
            if (attempt >= maxRetries) {
                log.error("commit: max retries exceeded for batch={} (limit={})", batchId, maxRetries);
                throw new RuntimeException("Max retries exceeded");
            }

            long backoffDelay = retryBackoffPolicy.computeBackoffNanos(attempt);

            log.debug(
                    "commit: CAS failed, backing off {}ns before retry batch={} attempt={}",
                    backoffDelay, batchId, attempt
            );

            LockSupport.parkNanos(backoffDelay);
        }
    }
}
