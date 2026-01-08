package com.inmemory.snapshotstore.core.shard;

import com.inmemory.snapshotstore.core.batch.BatchState;
import com.inmemory.snapshotstore.model.Snapshot;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;

/**
 * ShardSnapshotPartitioner
 *
 * <p><b>Why this class exists:</b>
 * The snapshot-store commits potentially large batches of snapshots. To support
 * parallelism and minimize lock contention, snapshots must be partitioned
 * deterministically by shard. This component is responsible for that partitioning.</p>
 *
 * <p><b>What it does:</b>
 * Given a list of {@link BatchState.TokenSnapshot}, it:
 * <ul>
 *   <li>Computes the shard index for each snapshot using a fast hash-based partitioner</li>
 *   <li>Groups snapshots by shard into an ordered map</li>
 *   <li>Extracts the ordered list of batch tokens to enable batch cleanup</li>
 * </ul></p>
 *
 * <p><b>How it works internally:</b>
 * - Uses entityId.hashCode() to determine shard assignment
 * - The shard count is assumed to be a power-of-two, enabling bitmasking to avoid expensive modulo
 * - Produces a {@link GroupResult} record containing:
 *     (a) per-shard snapshot lists
 *     (b) all batch tokens in original insertion order
 * </p>
 *
 * <p>Thread-safety: This class is stateless except for shardCount; all operations
 * use local collections and are inherently thread-safe.</p>
 */
@SuppressWarnings("ClassCanBeRecord")
public final class ShardSnapshotPartitioner {

    private static final Logger log = LoggerFactory.getLogger(ShardSnapshotPartitioner.class);

    /** Total number of shards. Must be power-of-two for the fast bitmask operation. */
    private final int shardCount;

    /**
     * @param shardCount number of shards into which snapshots must be partitioned.
     *                   For optimal bitmask performance, this should be a power of two.
     */
    public ShardSnapshotPartitioner(int shardCount) {
        if (shardCount <= 0) {
            throw new IllegalArgumentException("shardCount must be > 0");
        }
        this.shardCount = shardCount;
        log.debug("ShardSnapshotPartitioner initialized with shardCount={}", shardCount);
    }

    /**
     * Compute a shard index based on entityId hash.
     *
     * <p><b>Why masking instead of modulo:</b>
     * If shardCount is power-of-two, {@code x & (shardCount - 1)}
     * is significantly faster than {@code x % shardCount}.</p>
     *
     * @param entityId unique identifier of the entity
     * @return the shard index in [0, shardCount-1]
     */
    private int shardFor(String entityId) {
        int hash = entityId.hashCode();
        return (hash & 0x7fffffff) & (shardCount - 1); // strip sign, apply bitmask
    }

    /**
     * Partition a batch of tokenized snapshots into per-shard buckets.
     *
     * @param tokenSnapshots ordered list of (token + snapshot) entries representing a batch
     * @return a {@link GroupResult} containing:
     *         <ul>
     *           <li>per-shard snapshot lists</li>
     *           <li>ordered list of tokens (for cleanup in BatchState)</li>
     *         </ul>
     */
    public GroupResult group(List<BatchState.TokenSnapshot> tokenSnapshots) {

        // Per-shard grouped snapshots
        Map<Integer, List<Snapshot>> snapshotsByShard = new HashMap<>();

        // Ordered tokens list (preserve batch insertion order)
        List<UUID> orderedTokens = new ArrayList<>(tokenSnapshots.size());

        // Partition each snapshot into its shard
        for (BatchState.TokenSnapshot entry : tokenSnapshots) {
            Snapshot snapshot = entry.snapshot();
            int shardIndex = shardFor(snapshot.entityId());

            snapshotsByShard
                    .computeIfAbsent(shardIndex, k -> new ArrayList<>())
                    .add(snapshot);

            orderedTokens.add(entry.token());
        }

        log.debug(
                "Partitioned {} snapshots across {} shard(s)",
                tokenSnapshots.size(),
                snapshotsByShard.size()
        );

        return new GroupResult(snapshotsByShard, orderedTokens);
    }

    /**
     * Immutable result of partitioning: the per-shard mapping and ordered token list.
     * <p>This is a perfect use-case for records — immutable value carrier.</p>
     */
    public record GroupResult(
            Map<Integer, List<Snapshot>> perShardSnapshots,
            List<UUID> orderedTokens
    ) { }
}
