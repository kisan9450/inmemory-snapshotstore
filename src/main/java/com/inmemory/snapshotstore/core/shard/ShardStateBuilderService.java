package com.inmemory.snapshotstore.core.shard;

import com.inmemory.snapshotstore.model.Snapshot;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.StructuredTaskScope;

/**
 * ShardStateBuilderService
 *
 * <p><b>Why this class exists:</b>
 * During commit we need to prepare per-shard candidate maps by merging incoming snapshots
 * with a shard's base map. This work can be CPU-bound (merge logic) and benefits from
 * parallelism across shards. This service centralizes the logic for building and installing
 * those candidate maps either sequentially (single-threaded) or in parallel (virtual threads).</p>
 *
 * <p><b>What it does:</b>
 * - For each shard touched by a batch, builds a merged immutable map of entityId -> Snapshot
 *   using the shard's base version as the merge starting point.
 * - Installs those merged maps into the {@link ShardStateManager} under the provided
 *   candidateVersion key (optimistic path).</p>
 *
 * <p><b>How it works:</b>
 * - Sequential path calls directly into the shard manager to process all shards on the calling thread.
 * - Parallel path uses {@link StructuredTaskScope.ShutdownOnFailure} to fork a virtual thread
 *   per shard. Each fork computes the shard merged map and installs it via shardManager. If any
 *   fork fails the scope shuts down and the exception is propagated.</p>
 *
 */
@SuppressWarnings("ClassCanBeRecord")
public final class ShardStateBuilderService {
    private static final Logger log = LoggerFactory.getLogger(ShardStateBuilderService.class);

    /** Manager responsible for per-shard versioned state. */
    private final ShardStateManager shardManager;

    public ShardStateBuilderService(ShardStateManager shardManager) {
        this.shardManager = Objects.requireNonNull(shardManager, "shardManager");
    }

    /**
     * Install candidate maps sequentially on the calling thread.
     *
     * <p>Use this for small batches or when parallelism isn't beneficial (single-shard batch).</p>
     *
     * @param candidateVersion version under which candidate maps will be installed
     * @param perShard map of shardIndex -> list of snapshots to merge for that shard
     * @param baseVersion base version to use when merging (floor entry used by shard manager)
     */
    public void installSequential(long candidateVersion,
                                  Map<Integer, List<Snapshot>> perShard,
                                  long baseVersion) {

        Objects.requireNonNull(perShard, "perShard");
        if (perShard.isEmpty()) {
            log.debug("installSequential: nothing to install for candidateVersion={}", candidateVersion);
            return;
        }

        log.debug("installSequential: installing candidateVersion={} for {} shard(s)", candidateVersion, perShard.size());
        shardManager.installCandidateMaps(candidateVersion, perShard, baseVersion);
        log.debug("installSequential: installed candidateVersion={}", candidateVersion);
    }

    /**
     * Parallel install using {@link StructuredTaskScope.ShutdownOnFailure}.
     *
     * <p>Each fork() executes in a virtual thread automatically. We rely on the scope to
     * shut down all forks on the first failure and to aggregate exceptions. No manual
     * executor creation or shutdown is required.</p>
     *
     * Failure modes:
     * - InterruptedException: thread was interrupted while joining; we restore interrupt status
     *   and wrap in a RuntimeException.
     * - ExecutionException: a fork failed; we rethrow the cause as RuntimeException.
     *
     * @param candidateVersion version under which candidate maps will be installed
     * @param perShard map of shardIndex -> snapshots to merge for that shard
     * @param baseVersion base version to use when merging
     */
    public void installParallel(long candidateVersion,
                                Map<Integer, List<Snapshot>> perShard,
                                long baseVersion) {

        Objects.requireNonNull(perShard, "perShard");
        if (perShard.isEmpty()) {
            log.debug("installParallel: nothing to install for candidateVersion={}", candidateVersion);
            return;
        }

        log.debug("installParallel: installing candidateVersion={} in parallel for {} shard(s)",
                candidateVersion, perShard.size());

        /*
         * StructuredTaskScope.ShutdownOnFailure will:
         *  - fork virtual threads for each shard task,
         *  - terminate remaining tasks when any task throws,
         *  - allow join()/throwIfFailed() to propagate exceptions.
         */
        try (var scope = new StructuredTaskScope.ShutdownOnFailure()) {

            for (var entry : perShard.entrySet()) {
                final int shardIndex = entry.getKey();
                final List<Snapshot> snapshots = entry.getValue();

                // Fork a virtual thread to build the merged map and install it as candidate
                scope.fork(() -> {
                    // Build merged immutable map for the shard (uses shardManager logic)
                    var merged = shardManager.buildMergedMapForShard(shardIndex, baseVersion, snapshots);

                    // Install candidate map for this shard (concurrent-safe)
                    shardManager.putCandidateMap(shardIndex, candidateVersion, merged);

                    // Return null because fork requires a Callable-like return
                    return null;
                });
            }

            // Wait for all forks; if any fork failed the scope will have recorded it
            scope.join();
            scope.throwIfFailed();

            log.debug("installParallel: successfully installed candidateVersion={} for {} shard(s)",
                    candidateVersion, perShard.size());

        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            log.error("installParallel: interrupted while installing candidateVersion={}", candidateVersion, ie);
            throw new RuntimeException("Interrupted during parallel install", ie);

        } catch (ExecutionException ee) {
            // The cause of the failure is propagated to the caller
            log.error("installParallel: parallel install failed for candidateVersion={}", candidateVersion, ee.getCause());
            throw new RuntimeException("Parallel install failed", ee.getCause());
        }
    }
}
