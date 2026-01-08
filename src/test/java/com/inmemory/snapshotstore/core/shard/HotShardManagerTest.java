package com.inmemory.snapshotstore.core.shard;

import com.inmemory.snapshotstore.model.Snapshot;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for HotShardManager.
 *
 * Covers:
 *  - recording failures and marking shards "hot" when threshold is reached
 *  - reset behavior clearing hot flags and counters
 *  - smoke test for fallbackPublish to validate signature + basic locking path
 *
 * Note: fallbackPublish is integration-like (it applies changes into a real ShardStateManager).
 * This test uses empty per-shard lists to ensure the method executes without needing actual Snapshot payloads.
 */
class HotShardManagerTest {

    /**
     * Validate failure counting and hot-marking behavior:
     *  - threshold=2 means a shard must see 2 recorded failures to be considered hot.
     *  - after resetShards, counters are cleared and the shard should no longer be hot until threshold reached again.
     */
    @Test
    void recordFailuresMarkHotAndReset() {
        // hotThreshold=2, cooldownMs=1000, shardCount=4
        HotShardManager hotMgr = new HotShardManager(2, 1000L, 4);

        // 1) First failure increments counters but doesn't mark hot yet
        boolean hotAfterFirst = hotMgr.recordFailuresAndCheckHot(Set.of(1, 2));
        assertFalse(hotAfterFirst, "After 1 failure per shard (threshold=2), shard should not be hot yet");

        // 2) Second failure for shard 1 reaches threshold -> should be marked hot
        boolean hotAfterSecond = hotMgr.recordFailuresAndCheckHot(Set.of(1));
        assertTrue(hotAfterSecond, "After reaching threshold, shard should be reported hot");

        // 3) Reset shard 1 (simulate successful publish), clearing counters/hot flag
        hotMgr.resetShards(Set.of(1));

        // 4) Another single failure should NOT be hot because counter was reset
        boolean postResetHot = hotMgr.recordFailuresAndCheckHot(Set.of(1));
        assertFalse(postResetHot, "After reset, a single failure should be below threshold (not hot)");
    }

    /**
     * Smoke test for fallbackPublish:
     *  - Ensures signature is correct and fallbackPublish can execute on a real ShardStateManager.
     *  - We pass empty per-shard lists typed to Snapshot to satisfy generics.
     *
     * This test does not validate the full semantics of applyLockedPublish (that is covered in ShardStateManager tests),
     * but ensures fallback path can run end-to-end and returns a positive version number.
     */
    @Test
    void fallbackPublish_signatureAndLockingBehavior_smoke() {
        // Create a real shard manager with 2 shards (required by fallbackPublish)
        ShardStateManager shardManager = new ShardStateManager(2);

        // hotThreshold=1 to force fallback path candidate in other tests if needed; cooldown small for speed
        HotShardManager hotShardManager = new HotShardManager(1, 100L, 2);

        // Build a per-shard input typed as List<Snapshot> (empty lists)
        // Use Collections.emptyList() which is properly typed when assigned to List<Snapshot>
        java.util.Map<Integer, java.util.List<Snapshot>> perShard =
                java.util.Map.of(0, Collections.<Snapshot>emptyList(), 1, Collections.<Snapshot>emptyList());

        // Minimal BatchState required by fallbackPublish; fallback will mark it COMMITTED internally
        var batchId = java.util.UUID.randomUUID();
        var batchState = new com.inmemory.snapshotstore.core.batch.BatchState();

        // Provide versionCounter and committedVersion longs for fallback to use/advance.
        AtomicLong versionCounter = new AtomicLong(100L);
        AtomicLong committedVersion = new AtomicLong(100L);

        // Execute fallback publish — should return a new version number (> 100)
        long published = hotShardManager.fallbackPublish(batchId, batchState, perShard, shardManager, versionCounter, committedVersion);

        assertTrue(published > 100L, "fallbackPublish should return a new published version greater than the provided base");
    }
}
