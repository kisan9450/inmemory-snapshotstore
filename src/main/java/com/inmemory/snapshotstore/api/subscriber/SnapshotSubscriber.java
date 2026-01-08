package com.inmemory.snapshotstore.api.subscriber;

import com.inmemory.snapshotstore.model.Snapshot;

import java.util.Optional;

/**
 * SnapshotSubscriber
 * ------------------
 * <p><b>Why this interface exists:</b>
 * Defines the minimal, read-only contract for consumers that retrieve the latest
 * committed snapshot for a given entity. This is intentionally small so subscriber
 * code cannot interfere with publishing, staging, or versioning logic.</p>
 *
 * <p><b>What it does:</b></p>
 * <ul>
 *   <li>Allows a client to query the most recent, fully committed snapshot of an entity.</li>
 *   <li>Guarantees snapshot visibility based solely on the store's committed version.</li>
 *   <li>Ensures consumers never see uncommitted, partially applied, or intermediate data.</li>
 * </ul>
 *
 * <p><b>How it integrates with the system:</b></p>
 * <ul>
 *   <li>Underlying implementation uses sharded, versioned immutable maps.</li>
 *   <li>Calls are extremely fast (O(log V) shard lookup + O(1) map read).</li>
 *   <li>Reads never block publishers or commits (lock-free on the read path).</li>
 * </ul>
 *
 * <p><b>Thread-safety expectations:</b></p>
 * - Implementations must be thread-safe and should not mutate internal state.<br>
 * - Multiple subscribers can safely query concurrently.<br>
 * - Reads must be consistent with the latest successfully published version.</p>
 */
public interface SnapshotSubscriber {

    /**
     * Retrieve the latest committed snapshot associated with the given entityId.
     *
     * <p><b>Behavioral guarantees:</b></p>
     * <ul>
     *   <li>Returns exactly one snapshot: the one with the highest timestamp visible
     *       at the current committed version.</li>
     *   <li>If no matching snapshot exists, returns {@link Optional#empty()}.</li>
     *   <li>Never returns uncommitted or partially applied data.</li>
     * </ul>
     *
     * @param entityId unique identifier of the entity (non-null)
     * @return optional containing the latest committed snapshot
     */
    Optional<Snapshot> getLatestSnapshot(String entityId);
}
