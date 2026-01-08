package com.inmemory.snapshotstore.core.shard;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.inmemory.snapshotstore.model.Snapshot;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for {@link ShardStateManager}.
 *
 * These tests validate:
 *  1. Timestamp-based merge semantics (latest timestamp wins).
 *  2. Candidate map installation and retrieval using floorEntry().
 *  3. GC trimming of old versions and its impact on lookup.
 *
 * ShardStateManager is the core MVCC storage layer, using per-shard
 * ConcurrentSkipListMaps mapping: version → immutable entity snapshot map.
 */
class ShardStateManagerTest {

    private final ObjectMapper M = new ObjectMapper();

    /**
     * Ensures merge logic picks the snapshot with the newest timestamp
     * when two snapshots for the same entity appear in the same shard.
     *
     * Flow:
     *  - Build merged map for shard 0 using older + newer snapshot.
     *  - Expect output map to contain only the newer snapshot.
     */
    @Test
    void buildMergedMapChoosesLatestTimestamp() throws Exception {
        ShardStateManager mgr = new ShardStateManager(2);

        JsonNode a1 = M.readTree("{\"v\":1}");
        JsonNode a2 = M.readTree("{\"v\":2}");

        // Older timestamp snapshot
        Snapshot older = new Snapshot(
                "E",
                Instant.parse("2025-01-01T00:00:00Z"),
                a1
        );

        // Newer timestamp snapshot (should win merge)
        Snapshot newer = new Snapshot(
                "E",
                Instant.parse("2025-06-01T00:00:00Z"),
                a2
        );

        // Build merged map (baseVersion=0 → empty base map)
        var merged = mgr.buildMergedMapForShard(0, 0L, List.of(older, newer));

        // Only one entity key should exist
        assertEquals(1, merged.size(), "Merged map must contain only the last timestamp for entity 'E'");

        // And the winner must be the newer snapshot
        assertEquals(newer, merged.get("E"),
                "Latest timestamp snapshot should win during merge");
    }

    /**
     * Verifies:
     *  - putCandidateMap() stores a versioned map
     *  - getLatestSnapshotAtVersion() uses floorEntry() correctly
     *  - gcOldVersions() clears versioned maps older than minKeep threshold
     *
     * Steps:
     *  1. Lookup snapshot at version 0 → empty.
     *  2. Install candidate map at version 5.
     *  3. Lookup snapshot at version 5 → present.
     *  4. Run GC with minKeep=90 → version 5 removed.
     *  5. Lookup snapshot again → empty.
     */
    @Test
    void putCandidateAndFloorLookupAndGc() throws Exception {
        ShardStateManager mgr = new ShardStateManager(1);

        JsonNode p = M.readTree("{\"x\":1}");
        Snapshot s = new Snapshot("K", Instant.now(), p);

        // Version 0 contains only the baseline empty map
        Optional<Snapshot> before = mgr.getLatestSnapshotAtVersion(0, 0L, "K");
        assertTrue(before.isEmpty(), "Baseline version should not contain any snapshot");

        // Install candidate version 5
        var merged = mgr.buildMergedMapForShard(0, 0L, List.of(s));
        mgr.putCandidateMap(0, 5L, merged);

        // Lookup at version 5 → should return snapshot K
        Optional<Snapshot> after = mgr.getLatestSnapshotAtVersion(0, 5L, "K");
        assertTrue(after.isPresent(), "Snapshot should be visible at candidateVersion=5");
        assertEquals("K", after.get().entityId());

        // GC all versions < (100 - 10) = 90
        // version 5 < 90 → should be removed
        mgr.gcOldVersions(100L, 10);

        // Lookup again → version 5 no longer exists
        Optional<Snapshot> afterGc = mgr.getLatestSnapshotAtVersion(0, 5L, "K");
        assertTrue(afterGc.isEmpty(),
                "Snapshot at version 5 must be removed by GC (version < minKeep)");
    }
}
