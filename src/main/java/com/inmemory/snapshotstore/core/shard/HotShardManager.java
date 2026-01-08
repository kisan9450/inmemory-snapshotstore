package com.inmemory.snapshotstore.core.shard;

import com.inmemory.snapshotstore.core.batch.BatchState;
import com.inmemory.snapshotstore.model.Snapshot;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

/**
 * HotShardManager
 *
 * <p><b>Why this class exists:</b>
 * When optimistic CAS-based publishing experiences repeated contention on a shard,
 * progress may stall. This component detects such \"hot\" shards (sustained CAS failures)
 * and provides a lock-based fallback publish path that acquires per-shard locks in
 * a deterministic order to guarantee forward progress.</p>
 *
 * <p><b>Responsibilities:</b>
 * <ul>
 *   <li>Track per-shard failure counters and mark shards as hot for a cooldown window.</li>
 *   <li>Reset failure counters after successful publishes.</li>
 *   <li>Provide a lock-based fallback publish method that applies updates while holding
 *       per-shard locks (acquired in ascending order to avoid deadlocks) and atomically
 *       publishes a new version.</li>
 * </ul></p>
 *
 * <p><b>Concurrency / correctness:</b>
 * - All maps use concurrent collections for thread-safety.
 * - Fallback publish acquires locks in ascending shard id order (deadlock-free).
 * - Fallback publish marks the provided {@link BatchState} as COMMITTED but does NOT remove
 *   the corresponding entry from the caller's batches map — the caller must remove it.</p>
 */
public final class HotShardManager {
    private static final Logger log = LoggerFactory.getLogger(HotShardManager.class);

    /** Per-shard counter of recent CAS failures (increments on each failed attempt). */
    private final ConcurrentMap<Integer, AtomicLong> shardFailureCounters = new ConcurrentHashMap<>();

    /** Per-shard timestamp (epoch millis) until which the shard is considered hot (cooldown). */
    private final ConcurrentMap<Integer, Long> shardHotExpiry = new ConcurrentHashMap<>();

    /** Per-shard ReentrantLock used only by the fallback publish path (created lazily). */
    private final ConcurrentMap<Integer, ReentrantLock> shardLockMap = new ConcurrentHashMap<>();

    /** Number of failures on a shard before it is considered hot and triggers fallback. */
    private final long hotRetryThreshold;

    /** Cooldown window (millis) during which a shard remains considered hot after threshold reached. */
    private final long hotCooldownMillis;

    /**
     * @param hotRetryThreshold minimal number of failures to mark a shard hot (must be >= 1)
     * @param hotCooldownMillis cooldown duration in milliseconds to treat a shard as hot
     * @param shardCount (unused but kept to parallel other managers) - not used here
     */
    public HotShardManager(long hotRetryThreshold, long hotCooldownMillis, int shardCount) {
        if (hotRetryThreshold < 1) throw new IllegalArgumentException("hotRetryThreshold must be >= 1");
        if (hotCooldownMillis < 0) throw new IllegalArgumentException("hotCooldownMillis must be >= 0");
        this.hotRetryThreshold = hotRetryThreshold;
        this.hotCooldownMillis = hotCooldownMillis;
        log.debug("HotShardManager initialized: hotRetryThreshold={}, hotCooldownMillis={}", hotRetryThreshold, hotCooldownMillis);
    }



    // Failure tracking / hot detection
    /**
     * Record CAS failures for the touched shards and determine if any of them should be
     * considered hot (i.e., trigger fallback). This method increments per-shard failure
     * counters and sets a hot expiry when threshold is reached.
     *
     * @param touchedShards set of shard indices touched by the failing commit attempt
     * @return true if at least one touched shard is currently considered hot
     */
    public boolean recordFailuresAndCheckHot(Set<Integer> touchedShards) {
        boolean anyHot = false;
        long now = System.currentTimeMillis();

        for (Integer shardId : touchedShards) {
            // Get or create failure counter
            AtomicLong counter = shardFailureCounters.computeIfAbsent(shardId, k -> new AtomicLong(0L));
            long count = counter.incrementAndGet();

            // If shard is already in hot window, it's hot
            Long expiry = shardHotExpiry.get(shardId);
            if (expiry != null && expiry > now) {
                anyHot = true;
                log.debug("recordFailuresAndCheckHot: shard {} still hot until {}", shardId, expiry);
                continue;
            }

            // If counter reached threshold, mark as hot and reset counter
            if (count >= hotRetryThreshold) {
                long until = now + hotCooldownMillis;
                shardHotExpiry.put(shardId, until);
                counter.set(0L); // reset counter after marking hot
                anyHot = true;
                log.info("recordFailuresAndCheckHot: shard {} marked HOT until {} after {} failures", shardId, until, count);
            } else {
                log.debug("recordFailuresAndCheckHot: shard {} failure count={}", shardId, count);
            }
        }

        return anyHot;
    }

    /**
     * Reset failure counters and clear hot flags for the given shards.
     * Called after a successful publishing to restore normal optimistic flow.
     *
     * @param shards set of shard ids to reset
     */
    public void resetShards(Set<Integer> shards) {
        for (Integer shardId : shards) {
            AtomicLong counter = shardFailureCounters.get(shardId);
            if (counter != null) counter.set(0L);
            shardHotExpiry.remove(shardId);
        }
        log.debug("resetShards: reset {} shard(s)", shards.size());
    }




    // Fallback publish (lock-based) - guarantees progress
    /**
     * Fallback publish path that:
     *  1. Acquires per-shard locks in ascending order (deadlock-free).
     *  2. Calls {@link ShardStateManager#applyLockedPublish(long, Map, long)} to apply updates.
     *  3. Atomically sets the provided committedVersion to the newVersion.
     *  4. Marks the passed BatchState COMMITTED (caller still must remove batch entry).

     * Important: this method expects a caller-provided {@code committedVersion} (AtomicLong)
     * to be the authoritative-committed version reference (typically a wrapper around the
     * service's committedVersion). The method will set committedVersion to the new value.
     *
     * @param batchId           id of the batch being published (used for logging)
     * @param state             batch state to mark COMMITTED after successful publish
     * @param perShard          map shardIndex -> list of snapshots to apply
     * @param shardManager      shard manager used to apply locked publish
     * @param versionCounter    monotonic counter used to generate new version (AtomicLong)
     * @param committedVersion  AtomicLong representing currently visible committed version (will be set)
     * @return the published version number
     */
    public long fallbackPublish(UUID batchId,
                                BatchState state,
                                Map<Integer, List<Snapshot>> perShard,
                                ShardStateManager shardManager,
                                java.util.concurrent.atomic.AtomicLong versionCounter,
                                java.util.concurrent.atomic.AtomicLong committedVersion) {

        // Defensive null checks
        Objects.requireNonNull(batchId, "batchId");
        Objects.requireNonNull(state, "state");
        Objects.requireNonNull(perShard, "perShard");
        Objects.requireNonNull(shardManager, "shardManager");
        Objects.requireNonNull(versionCounter, "versionCounter");
        Objects.requireNonNull(committedVersion, "committedVersion");

        if (perShard.isEmpty()) {
            // Nothing to apply — mark committed and return current version
            long curr = committedVersion.get();
            state.trySetStatus(BatchState.Status.OPEN, BatchState.Status.COMMITTED);
            log.info("fallbackPublish: no-op for batch {} (no shards), committedVersion={}", batchId, curr);
            return curr;
        }

        // Acquire locks for relevant shards in ascending order to avoid deadlocks
        List<Integer> shards = new ArrayList<>(perShard.keySet());
        Collections.sort(shards);

        List<ReentrantLock> acquiredLocks = new ArrayList<>(shards.size());
        for (Integer shardId : shards) {
            ReentrantLock lock = shardLockMap.computeIfAbsent(shardId, k -> new ReentrantLock());
            lock.lock();
            acquiredLocks.add(lock);
        }

        try {
            long base = committedVersion.get();
            long newVersion = versionCounter.incrementAndGet();

            // Apply updates while holding locks
            shardManager.applyLockedPublish(newVersion, perShard, base);

            // Atomically publish visible version by setting the committedVersion AtomicLong
            committedVersion.set(newVersion);

            // Mark batch committed (bookkeeping). Caller still responsible for removing from batches map.
            state.trySetStatus(BatchState.Status.OPEN, BatchState.Status.COMMITTED);

            // Reset failure counters & hot flags on these shards since we successfully published
            for (Integer shardId : shards) {
                AtomicLong counter = shardFailureCounters.get(shardId);
                if (counter != null) counter.set(0L);
                shardHotExpiry.remove(shardId);
            }

            log.info("fallbackPublish: batch {} published version {} (shards={})", batchId, newVersion, shards.size());
            return newVersion;

        } finally {
            // Release locks in reverse order
            for (int i = acquiredLocks.size() - 1; i >= 0; i--) {
                try {
                    acquiredLocks.get(i).unlock();
                } catch (IllegalMonitorStateException imsEx) {
                    log.error("fallbackPublish: attempted to unlock a lock not held (shard index {})", i, imsEx);
                }
            }
        }
    }
}
