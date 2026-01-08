package com.inmemory.snapshotstore.core.shard;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.inmemory.snapshotstore.model.Snapshot;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for ShardStateBuilderService.
 *
 * Tests both sequential and parallel installation paths to ensure candidate maps
 * are constructed and written into the ShardStateManager under the candidateVersion.
 *
 * Note: installParallel uses StructuredTaskScope (virtual threads). Ensure your JDK supports it.
 */
class ShardStateBuilderServiceTest {

    private final ObjectMapper M = new ObjectMapper();

    /**
     * installSequential should build merged maps and install them at candidateVersion.
     * We check that a snapshot is present when querying the shard at that version.
     */
    @Test
    void installSequential_buildsAndInstallsCandidateMap() throws Exception {
        // single-shard manager
        ShardStateManager shardManager = new ShardStateManager(1);
        ShardStateBuilderService builder = new ShardStateBuilderService(shardManager);

        // create a snapshot for shard 0
        Snapshot s = new Snapshot("K1", Instant.now(), M.readTree("{\"x\":1}"));

        long candidateVersion = 10L;
        long baseVersion = 0L;

        // perShard map: shard 0 -> list containing s
        Map<Integer, List<Snapshot>> perShard = Map.of(0, List.of(s));

        // Act: install sequentially
        builder.installSequential(candidateVersion, perShard, baseVersion);

        // Assert: snapshot visible at candidateVersion
        Optional<Snapshot> res = shardManager.getLatestSnapshotAtVersion(0, candidateVersion, "K1");
        assertTrue(res.isPresent(), "Snapshot K1 should be present after sequential install at candidateVersion");
        assertEquals("K1", res.get().entityId());
    }

    /**
     * installParallel should parallelize installs across multiple shards and write candidate maps.
     *
     * This test uses 2 shards and ensures both shards have their snapshots installed at candidateVersion.
     */
    @Test
    void installParallel_installsAcrossShards() throws Exception {
        // 2 shards
        ShardStateManager shardManager = new ShardStateManager(2);
        ShardStateBuilderService builder = new ShardStateBuilderService(shardManager);

        // snapshot for shard 0 and shard 1 (we directly map to shard indices by constructing perShard map)
        Snapshot s0 = new Snapshot("P0", Instant.now(), M.readTree("{\"a\":0}"));
        Snapshot s1 = new Snapshot("P1", Instant.now(), M.readTree("{\"b\":1}"));

        long candidateVersion = 7L;
        long baseVersion = 0L;

        Map<Integer, List<Snapshot>> perShard = Map.of(
                0, List.of(s0),
                1, List.of(s1)
        );

        // Act: parallel install
        builder.installParallel(candidateVersion, perShard, baseVersion);

        // Assert: both shards contain their snapshots at that candidateVersion
        Optional<Snapshot> r0 = shardManager.getLatestSnapshotAtVersion(0, candidateVersion, "P0");
        Optional<Snapshot> r1 = shardManager.getLatestSnapshotAtVersion(1, candidateVersion, "P1");

        assertTrue(r0.isPresent(), "Shard 0 should contain P0 after parallel install");
        assertEquals("P0", r0.get().entityId());

        assertTrue(r1.isPresent(), "Shard 1 should contain P1 after parallel install");
        assertEquals("P1", r1.get().entityId());
    }

    /**
     * installParallel/Sequential with empty perShard map should be a no-op (no exception).
     */
    @Test
    void install_noopWhenPerShardEmpty() {
        ShardStateManager shardManager = new ShardStateManager(2);
        ShardStateBuilderService builder = new ShardStateBuilderService(shardManager);

        // No shards touched -> nothing to install (should not throw)
        builder.installSequential(1L, Map.of(), 0L);
        builder.installParallel(2L, Map.of(), 0L);
    }
}
