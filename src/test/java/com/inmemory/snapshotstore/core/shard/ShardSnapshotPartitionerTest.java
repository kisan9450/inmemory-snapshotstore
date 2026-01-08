package com.inmemory.snapshotstore.core.shard;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.inmemory.snapshotstore.core.batch.BatchState;
import com.inmemory.snapshotstore.model.Snapshot;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for ShardSnapshotPartitioner.
 *
 * These tests ensure deterministic partitioning by shard index and that the
 * ordered token list preserves batch insertion order (used later for cleanup).
 */
class ShardSnapshotPartitionerTest {

    private final ObjectMapper M = new ObjectMapper();

    /**
     * Verifies that partition() groups snapshots into per-shard buckets and preserves token order.
     *
     * Steps:
     *  - create a BatchState and offer snapshots (which produces tokenized entries)
     *  - call partitioner.group(peekAll()) and validate:
     *      * orderedTokens are in the same order as peekAll()
     *      * each snapshot appears in the expected shard bucket
     */
    @Test
    void group_partitionsByShardAndPreservesTokenOrder() throws Exception {
        int shards = 4; // power-of-two recommended
        ShardSnapshotPartitioner partitioner = new ShardSnapshotPartitioner(shards);

        BatchState batch = new BatchState();

        // Create snapshots whose entityIds map to (possibly) different shards.
        // We don't rely on specific shard numbers here other than consistency.
        Snapshot s1 = new Snapshot("alpha-1", Instant.now(), M.readTree("{\"v\":1}"));
        Snapshot s2 = new Snapshot("beta-2", Instant.now(), M.readTree("{\"v\":2}"));
        Snapshot s3 = new Snapshot("alpha-3", Instant.now(), M.readTree("{\"v\":3}")); // same prefix as s1 to increase chance of shard collision

        // Offer them in this order to batch (token queue preserves insertion order)
        batch.offerAll(List.of(s1, s2, s3));

        // peekAll returns TokenSnapshot entries in insertion order
        var tokenSnapshots = batch.peekAll();
        assertEquals(3, tokenSnapshots.size(), "peekAll should return three tokenized snapshots");

        // Partition using the partitioner
        ShardSnapshotPartitioner.GroupResult grouped = partitioner.group(tokenSnapshots);

        // Validate ordered tokens match the peekAll tokens (preserved insertion order)
        List<UUID> orderedFromPeek = tokenSnapshots.stream().map(ts -> ts.token()).toList();
        assertEquals(orderedFromPeek, grouped.orderedTokens(), "orderedTokens must preserve insertion order from peekAll");

        // Each tokenSnapshot's snapshot must appear in the per-shard lists
        // We simply verify that total counts match and that snapshots exist in some shard
        int totalCount = grouped.perShardSnapshots().values().stream().mapToInt(List::size).sum();
        assertEquals(3, totalCount, "Total number of partitioned snapshots must equal input count");

        // Check that snapshots are present somewhere and retain identity by entityId
        Map<Integer, List<Snapshot>> perShard = grouped.perShardSnapshots();
        boolean foundAlpha1 = perShard.values().stream().flatMap(List::stream).anyMatch(s -> s.entityId().equals("alpha-1"));
        boolean foundBeta2  = perShard.values().stream().flatMap(List::stream).anyMatch(s -> s.entityId().equals("beta-2"));
        boolean foundAlpha3 = perShard.values().stream().flatMap(List::stream).anyMatch(s -> s.entityId().equals("alpha-3"));

        assertTrue(foundAlpha1 && foundBeta2 && foundAlpha3, "All snapshots must be found in per-shard buckets");
    }

    /**
     * Verifies that grouping an empty token list yields empty per-shard map and empty tokens list.
     */
    @Test
    void group_emptyInputProducesEmptyResult() {
        ShardSnapshotPartitioner partitioner = new ShardSnapshotPartitioner(8);
        ShardSnapshotPartitioner.GroupResult grouped = partitioner.group(List.of());
        assertTrue(grouped.perShardSnapshots().isEmpty(), "perShardSnapshots should be empty for empty input");
        assertTrue(grouped.orderedTokens().isEmpty(), "orderedTokens should be empty for empty input");
    }
}
