package com.inmemory.snapshotstore.core.shard;

import com.inmemory.snapshotstore.model.Snapshot;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.ConcurrentSkipListMap;

/**
 * ShardStateManager
 *
 * <p><b>Why this class:</b>
 * Provides versioned, per-shard immutable maps of {@code entityId -> Snapshot} for the in-memory
 * snapshot store. It optimizes for very low-latency reads at a given committed version while
 * supporting optimistic candidate installs and a locked fallback publish.</p>
 *
 * <p><b>What it does:</b>
 * <ul>
 *   <li>Maintains an array of per-shard {@link ConcurrentSkipListMap} keyed by version -> immutable Map.</li>
 *   <li>Supports building merged maps for a shard (merge by timestamp), installing candidate maps
 *       (optimistic path), removing candidates when CAS publish fails, and applying locked publishes
 *       for fallback.</li>
 *   <li>Provides fast read path using {@code floorEntry(version)} + O(1) map lookup.</li>
 * </ul></p>
 *
 * <p><b>How it works / trade-offs:</b>
 * - Each published version stores a full, immutable map for that shard. This favors read speed and
 *   simplicity at the cost of memory. For very large data sets you may switch to a delta/persistent
 *   structure to reduce memory duplication. <br>
 * - Candidate maps are installed under candidateVersion and must be removed when CAS publish fails
 *   to avoid buildup. <br>
 * - applyLockedPublish is used by fallback to atomically install maps while holding per-shard locks
 *   (locks are managed outside this class).</p>
 *
 * Thread-safety: uses concurrent collections; readers access immutable maps referenced by the skip-list.
 */
@SuppressWarnings("ClassCanBeRecord")
public final class ShardStateManager {

    private static final Logger log = LoggerFactory.getLogger(ShardStateManager.class);

    /**
     * Per-shard ordered maps: version -> immutable map(entityId -> Snapshot).
     * Note: array index = shardIndex. Each entry is a ConcurrentSkipListMap keyed by version.
     * Thread-safe, sorted, non-blocking Map.
     * The structure is an array ([]) of ConcurrentSkipListMap objects,
     * where each map organizes data by version number.
     */
    private final ConcurrentSkipListMap<Long, Map<String, Snapshot>>[] perShardVersionedMaps;

    /**
     * Construct manager with provided shard count. Each shard gets a ConcurrentSkipListMap and a
     * baseline empty map at version 0.
     * @param shardCount number of shards (must be >= 1)
     */
    @SuppressWarnings("unchecked")
    public ShardStateManager(int shardCount) {
        if (shardCount < 1) throw new IllegalArgumentException("shardCount must be >= 1");
        this.perShardVersionedMaps = new ConcurrentSkipListMap[shardCount];
        for (int i = 0; i < shardCount; i++) {
            perShardVersionedMaps[i] = new ConcurrentSkipListMap<>();
            perShardVersionedMaps[i].put(0L, Collections.emptyMap()); // baseline empty immutable map
        }
        log.info("ShardStateManager initialized with {} shard(s)", shardCount);
    }



    // Internal helpers
    /**
     * Validate that the shardIndex is within bounds for the configured shard array.
     * @throws IndexOutOfBoundsException if shardIndex is invalid
     */
    private void validateShardIndex(int shardIndex) {
        if (shardIndex < 0 || shardIndex >= perShardVersionedMaps.length) {
            throw new IndexOutOfBoundsException(STR."Invalid shardIndex: \{shardIndex}");
        }
    }

    /**
     * Locate the base immutable map for the given shard and baseVersion.
     * @param shardIndex index of the shard
     * @param baseVersion version to floor-search (inclusive)
     * @return immutable base map (never null; empty map if no floorEntry)
     */
    private Map<String, Snapshot> getBaseMap(int shardIndex, long baseVersion) {
        validateShardIndex(shardIndex);
        Map.Entry<Long, Map<String, Snapshot>> floor = perShardVersionedMaps[shardIndex].floorEntry(baseVersion);
        return (floor != null) ? floor.getValue() : Collections.emptyMap();
    }



    // Merge / install helpers
    /**
     * Build merged immutable map for a single shard.
     * <p>Merging semantics: for each entityId, choose the Snapshot with the latest timestamp.
     * The returned map is unmodifiable and safe to publish for readers.</p>
     * Complexity: O(m) where m = number of snapshots for this shard in the passed list.
     *
     * @param shardIndex shard to merge for
     * @param baseVersion base version to start merging from (floorEntry used)
     * @param snapshots list of incoming snapshots that belong to this shard
     * @return unmodifiable merged map of entityId -> Snapshot
     */
    public Map<String, Snapshot> buildMergedMapForShard(int shardIndex,
                                                        long baseVersion,
                                                        List<Snapshot> snapshots) {
        Objects.requireNonNull(snapshots, "snapshots");
        validateShardIndex(shardIndex);

        // Start from the base map visible at baseVersion (maybe empty)
        Map<String, Snapshot> base = getBaseMap(shardIndex, baseVersion);

        // Copy-on-write: create a mutable copy of base and apply merges
        Map<String, Snapshot> result = buildMergedSnapshotMap(snapshots, base);
        log.debug("buildMergedMapForShard: shard={} baseVersion={} mergedEntries={}",
                shardIndex, baseVersion, result.size());
        return result;
    }

    private static Map<String, Snapshot> buildMergedSnapshotMap(List<Snapshot> snapshots, Map<String, Snapshot> base) {
        Map<String, Snapshot> merged = new HashMap<>(base);

        for (Snapshot snap : snapshots) {
            String entityId = snap.entityId();
            Snapshot existing = merged.get(entityId);

            // Use timestamp to choose the most recent snapshot for this entity
            if (existing == null || snap.timestamp().isAfter(existing.timestamp())) {
                merged.put(entityId, snap);
            }
        }

        // Return an immutable view to guarantee readers see a stable map instance
        return Collections.unmodifiableMap(merged);
    }

    /**
     * Internal helper: process all shards for a given targetVersion.
     * Encapsulates building merged maps and putting them into the per-shard version maps.
     * This method is used by both optimistic installs and locked publishes.
     *
     * @param targetVersion the version key under which merged maps will be stored
     * @param snapshotsToApply map of shardIndex -> snapshots to process
     * @param baseVersion base version used for merge semantics
     */
    private void processAndPutMaps(long targetVersion,
                                   Map<Integer, List<Snapshot>> snapshotsToApply,
                                   long baseVersion) {
        Objects.requireNonNull(snapshotsToApply, "snapshotsToApply");
        if (snapshotsToApply.isEmpty()) return;

        for (Map.Entry<Integer, List<Snapshot>> e : snapshotsToApply.entrySet()) {
            int shardIndex = e.getKey();
            List<Snapshot> snaps = e.getValue();

            validateShardIndex(shardIndex);

            // 1. Build merged map for this shard (snapshot merging by timestamp)
            Map<String, Snapshot> merged = buildMergedMapForShard(shardIndex, baseVersion, snaps);

            // 2. Install the merged map under the target version key (optimistic candidate install)
            perShardVersionedMaps[shardIndex].put(targetVersion, merged);
            log.debug("processAndPutMaps: installed candidate map for shard={} version={} entries={}",
                    shardIndex, targetVersion, merged.size());
        }
    }



    // Public API (used by commit coordinator / fallback)
    /**
     * Install a single-shard candidate entry (used by parallel tasks).
     *
     * <p>Intended to be called from per-shard parallel tasks where the merged map was
     * computed already to avoid duplicate work.</p>
     *
     * @param shardIndex index of shard
     * @param candidateVersion version to install under
     * @param merged unmodifiable merged map for the shard
     */
    public void putCandidateMap(int shardIndex, long candidateVersion, Map<String, Snapshot> merged) {
        Objects.requireNonNull(merged, "merged");
        validateShardIndex(shardIndex);
        perShardVersionedMaps[shardIndex].put(candidateVersion, merged);
        log.trace("putCandidateMap: shard={} candidateVersion={} entries={}", shardIndex, candidateVersion, merged.size());
    }

    /**
     * Install candidate maps for the given candidateVersion (optimistic path).
     * This is the batched path used by the optimistic commit flow.
     *
     * @param candidateVersion candidate version under which maps are installed
     * @param perShard map of shardIndex -> snapshots to merge and install
     * @param baseVersion base version for merge semantics
     */
    public void installCandidateMaps(long candidateVersion,
                                     Map<Integer, List<Snapshot>> perShard,
                                     long baseVersion) {
        log.debug("installCandidateMaps: candidateVersion={} shardCount={}",
                candidateVersion, (perShard != null ? perShard.size() : 0));
        processAndPutMaps(candidateVersion, perShard, baseVersion);
        log.debug("installCandidateMaps: done candidateVersion={}", candidateVersion);
    }

    /**
     * Remove candidate maps (used when CAS publish fails).
     * This keeps memory bounded by cleaning up candidate entries that were not promoted.
     *
     * @param candidateVersion candidate version to remove
     * @param perShard map of shardIndex -> snapshots that were attempted for that candidate version
     */
    public void removeCandidateMaps(long candidateVersion, Map<Integer, List<Snapshot>> perShard) {
        if (perShard == null || perShard.isEmpty()) return;
        for (Integer shardIndex : perShard.keySet()) {
            validateShardIndex(shardIndex);
            perShardVersionedMaps[shardIndex].remove(candidateVersion);
            log.trace("removeCandidateMaps: removed candidate for shard={} version={}", shardIndex, candidateVersion);
        }
    }

    /**
     * Read helper: get latest snapshot for an entity at or before version.
     * Returns Optional.empty() when no entry exists for that entity at or before the version.
     * Complexity: O(log V) for floorEntry + O(1) map lookup, where V = versions stored in the shard map.
     *
     * @param shardIndex shard to query
     * @param version version threshold (inclusive)
     * @param entityId entity id to lookup
     * @return Optional containing the latest Snapshot if present
     */
    public Optional<Snapshot> getLatestSnapshotAtVersion(int shardIndex,
                                                         long version,
                                                         String entityId) {
        validateShardIndex(shardIndex);
        Map.Entry<Long, Map<String, Snapshot>> entry = perShardVersionedMaps[shardIndex].floorEntry(version);
        if (entry == null) return Optional.empty();
        return Optional.ofNullable(entry.getValue().get(entityId));
    }

    /**
     * Apply locked publish for fallback path.
     * Caller must hold appropriate per-shard locks when invoking this method.
     * This reuses the same merge-and-install semantics as the optimistic path.
     *
     * @param newVersion version to install
     * @param perShard map of shardIndex -> snapshots to merge and install
     * @param baseVersion base version to merge against
     */
    public void applyLockedPublish(long newVersion,
                                   Map<Integer, List<Snapshot>> perShard,
                                   long baseVersion) {
        // Caller must ensure they hold per-shard locks externally (HotShardManager acquires them)
        log.debug("applyLockedPublish: applying locked publish version={} shardCount={}",
                newVersion, (perShard != null ? perShard.size() : 0));
        processAndPutMaps(newVersion, perShard, baseVersion);
        log.debug("applyLockedPublish: applied locked publish version={}", newVersion);
    }

    /**
     * Retention-based cleanup to bound memory usage.
     * Keeps versions >= minKeep, where minKeep = max(0, newVersion - retainedVersionCount).
     * Note: this is a coarse window measured in version numbers.
     *
     * @param newVersion most recently published version
     * @param retainedVersionCount how many versions to retain (older versions are removed)
     */
    public void gcOldVersions(long newVersion, int retainedVersionCount) {
        long minKeep = Math.max(0L, newVersion - retainedVersionCount);
        for (int i = 0; i < perShardVersionedMaps.length; i++) {
            ConcurrentSkipListMap<Long, Map<String, Snapshot>> versions = perShardVersionedMaps[i];
            // headMap(minKeep) returns versions with key < minKeep, clear them to free memory
            versions.headMap(minKeep).clear();
            log.debug("gcOldVersions: shard={} trimmed versions < {}", i, minKeep);
        }
        log.debug("gcOldVersions: completed GC for newVersion={}, retainedVersionCount={}", newVersion, retainedVersionCount);
    }
}
