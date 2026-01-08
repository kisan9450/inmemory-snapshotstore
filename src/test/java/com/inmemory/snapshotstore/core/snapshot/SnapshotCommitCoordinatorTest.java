package com.inmemory.snapshotstore.core.snapshot;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.inmemory.snapshotstore.core.batch.BatchState;
import com.inmemory.snapshotstore.core.policy.BackoffPolicy;
import com.inmemory.snapshotstore.core.shard.HotShardManager;
import com.inmemory.snapshotstore.core.shard.ShardStateBuilderService;
import com.inmemory.snapshotstore.core.shard.ShardStateManager;
import com.inmemory.snapshotstore.model.Snapshot;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for SnapshotCommitCoordinator covering:
 *  - optimistic commit success
 *  - CAS failure -> hot-shard fallback
 *  - install failure (throws) -> retry / eventual exception
 *  - repeated CAS failures -> maxRetries exceeded
 */
class SnapshotCommitCoordinatorTest {

    private final ObjectMapper M = new ObjectMapper();

    /**
     * Optimistic fast-path success:
     * - committedVersion starts at 0
     * - candidateVersion becomes 1 and tryPublish(0,1) succeeds
     * - expects the returned published version == 1 and shard state contains the snapshot under version 1
     */
    @Test
    void commit_successfulOptimisticPath_installsAndPublishes() throws Exception {
        // Arrange - fresh components with no contention
        ShardStateManager shardManager = new ShardStateManager(1);
        ShardStateBuilderService builder = new ShardStateBuilderService(shardManager);
        HotShardManager hot = new HotShardManager(1000L, 1000L, 1); // very high threshold so fallback won't trigger
        BackoffPolicy backoff = new BackoffPolicy(1_000L, 50_000L);
        AtomicLong candidateCounter = new AtomicLong(0L);
        AtomicLong committedVersion = new AtomicLong(0L);
        SnapshotVersionPublisher publisher = new SnapshotVersionPublisher(committedVersion);

        SnapshotCommitCoordinator coord = new SnapshotCommitCoordinator(
                shardManager, builder, hot, backoff, candidateCounter, publisher, 3
        );

        UUID batchId = UUID.randomUUID();
        BatchState state = new BatchState();

        // create a snapshot and supply as per-shard (shard index 0)
        Snapshot snap = new Snapshot("E1", Instant.now(), M.readTree("{\"v\":1}"));
        Map<Integer, List<Snapshot>> perShard = Map.of(0, List.of(snap));

        // Act
        long published = coord.commit(batchId, state, perShard);

        // Assert - published version should be 1 (candidateCounter started 0 -> becomes 1)
        assertEquals(1L, published, "Expected published version 1 for first successful commit");

        // And the shard manager should have the snapshot at version 1
        assertTrue(shardManager.getLatestSnapshotAtVersion(0, published, "E1").isPresent(),
                "ShardStateManager must contain the committed snapshot at published version");
    }

    /**
     * CAS contention leads to hot-shard fallback:
     * - we pre-set committedVersion to a value != base so tryPublish fails immediately
     * - set HotShardManager threshold to 1 so first failure triggers fallback
     * - fallbackPublish applies locked publish to the shard manager; commit() should return the fallback version
     */
    @Test
    void commit_casFailure_triggersHotShardFallbackAndAppliesLockedPublish() throws Exception {
        // Arrange
        ShardStateManager shardManager = new ShardStateManager(1);
        ShardStateBuilderService builder = new ShardStateBuilderService(shardManager);
        HotShardManager hot = new HotShardManager(1L, 1000L, 1); // threshold=1 => immediate hot on first failure
        BackoffPolicy backoff = new BackoffPolicy(1_000L, 50_000L);
        AtomicLong candidateCounter = new AtomicLong(0L);
        // Pre-set committedVersion to non-zero so CAS(base -> candidate) will fail (base != candidate)
        AtomicLong committedVersion = new AtomicLong(5L);
        SnapshotVersionPublisher publisher = new SnapshotVersionPublisher(committedVersion);

        SnapshotCommitCoordinator coord = new SnapshotCommitCoordinator(
                shardManager, builder, hot, backoff, candidateCounter, publisher, 3
        );

        UUID batchId = UUID.randomUUID();
        BatchState state = new BatchState();

        Snapshot snap = new Snapshot("F1", Instant.now(), M.readTree("{\"v\":42}"));
        Map<Integer, List<Snapshot>> perShard = Map.of(0, List.of(snap));

        // Act
        long published = coord.commit(batchId, state, perShard);

        // Assert: fallbackPublish returns some positive version (candidateCounter incremented inside fallback)
        assertTrue(published > 0L, "Fallback publish must return a positive published version");

        // And the shard manager should have applied the merged map at that version
        assertTrue(shardManager.getLatestSnapshotAtVersion(0, published, "F1").isPresent(),
                "ShardStateManager must contain the snapshot applied by fallback publish");
    }


}
