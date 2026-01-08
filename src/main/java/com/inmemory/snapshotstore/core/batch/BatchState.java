package com.inmemory.snapshotstore.core.batch;

import com.inmemory.snapshotstore.model.Snapshot;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Per-batch staging container using a token-based approach that provides:
 *   - O(1) removal of specific snapshots by token (via a ConcurrentHashMap)
 *   - Ordered iteration of staged snapshots (via a ConcurrentLinkedQueue of tokens)
 *   - Atomic lifecycle transitions (OPEN -> COMMITTED / ABORTED) using an AtomicReference
 *
 * <p><b>Why this class:</b> Publishers upload snapshots in chunks as part of a logical batch.
 * We must stage those snapshots efficiently and preserve upload order (for deterministic
 * processing) while supporting O(1) removal of the exact snapshots that were committed. This
 * avoids copying or scanning large lists at finalize time.</p>
 *
 * <p><b>How it works:</b>
 *  - Each Snapshot offered gets a UUID token and is stored in {@code tokenToSnapshot} for O(1)
 *    lookup/removal.
 *  - {@code orderedTokenQueue} preserves insertion order of tokens so peekAll() yields snapshots
 *    in upload order. Queue entries can become tombstones when the map entry is removed.
 *  - Tombstones are reclaimed lazily via {@link #compact()}.</p>
 *
 * Thread-safety: All public methods are thread-safe and non-blocking. Lifecycle transitions use
 * compare-and-set to avoid double-finalization.
 */
public final class BatchState {

    private static final Logger log = LoggerFactory.getLogger(BatchState.class);

    /** Lifecycle states for the batch. */
    public enum Status { OPEN, COMMITTED, ABORTED }

    /**
     * Queue preserving insertion order of tokens. May contain tombstones (tokens whose
     * snapshot was removed from tokenToSnapshot). Using a queue gives non-blocking ordered iteration.
     */
    private final ConcurrentLinkedQueue<UUID> orderedTokenQueue = new ConcurrentLinkedQueue<>();

    /**
     * Map from token -> Snapshot. Live entries live here; removal is O(1). When a token is removed
     * its entry in orderedTokenQueue remains until compact() reclaims it.
     */
    private final ConcurrentHashMap<UUID, Snapshot> tokenToSnapshot = new ConcurrentHashMap<>();

    /** Atomic lifecycle state. Initialized to OPEN. */
    private final AtomicReference<Status> lifecycleStatus = new AtomicReference<>(Status.OPEN);


    // Constructors
    /** Create a new BatchState in OPEN status. */
    public BatchState() { }


    /**
     * Get current lifecycle status.
     * @return current {@link Status}
     */
    public Status getStatus() {
        return lifecycleStatus.get();
    }


    /**
     * Atomically set the lifecycle state if the current state equals {@code expect}.
     * Useful to ensure only one finalizer thread transitions the batch.
     *
     * @param expect expected state (e.g., OPEN)
     * @param update new state (e.g., COMMITTED)
     * @return true if transition succeeded
     */
    public boolean trySetStatus(Status expect, Status update) {
        boolean ok = lifecycleStatus.compareAndSet(expect, update);
        if (ok) log.debug("BatchState: status transition {} -> {}", expect, update);
        else log.debug("BatchState: status transition failed (expected {} but was {})", expect, lifecycleStatus.get());
        return ok;
    }



    // Staging API
    /**
     * Offer a chunk of snapshots into staging.
     * Notes:
     *  - Thread-safe and non-blocking.
     *  - Does not enforce the batch being OPEN (keeps the hot path fast). Callers who need stricter
     *    guarantees should check {@link #getStatus()} before calling.
     * Complexity: O(n) where n = snapshots.size(); each insertion is O(1).
     *
     * @param chunk list of snapshots (must not be null)
     */
    public void offerAll(List<Snapshot> chunk) {
        Objects.requireNonNull(chunk, "chunk");
        if (chunk.isEmpty()) {
            log.debug("offerAll: received empty chunk - ignoring");
            return;
        }

        // Assign a new token for each snapshot, store mapping and queue token for order.
        for (Snapshot snap : chunk) {
            UUID token = UUID.randomUUID();
            tokenToSnapshot.put(token, snap);   // O(1)
            orderedTokenQueue.offer(token);     // preserve insertion order
        }
        log.debug("offerAll: accepted {} snapshot(s); stagedCountApprox={}", chunk.size(), tokenToSnapshot.size());
    }



    // Read / cleanup API
    /**
     * Non-destructive peek of live token+snapshot pairs in insertion order.
     * Tokens removed concurrently are filtered out.
     * Complexity: O(q) where q = number of tokens in queue (but typically dominated by number of live tokens).
     *
     * @return ordered list of token+snapshot pairs
     */
    public List<TokenSnapshot> peekAll() {
        List<TokenSnapshot> result = new ArrayList<>();
        for (UUID token : orderedTokenQueue) {
            Snapshot s = tokenToSnapshot.get(token); // O(1) lookup
            if (s != null) result.add(new TokenSnapshot(token, s));
        }
        log.debug("peekAll: returning {} live token(s)", result.size());
        return result;
    }

    /**
     * Remove the given tokens from staging (O(1) per token). Returns how many removals succeeded.
     * The corresponding tokens remain in the queue as tombstones until compact() reclaims them.
     *
     * @param tokens collection of UUID tokens to remove (may be empty or null)
     */
    public void removeAllByTokens(Collection<UUID> tokens) {
        if (tokens == null || tokens.isEmpty()) return;

        int removed = 0;
        for (UUID token : tokens) {
            Snapshot prev = tokenToSnapshot.remove(token); // O(1)
            if (prev != null) removed++;
            // token remains in orderedTokenQueue as a tombstone; compaction is lazy
        }
        if (removed > 0) log.debug("removeAllByTokens: removed {} token(s)", removed);
    }



    /**
     * Best-effort compaction: remove leading tombstones from the ordered queue.
     * This helps bound queue growth if many removes have happened.
     * Characteristics:
     *  - Safe to run concurrently.
     *  - Stops at first live token to avoid scanning entire queue.
     */
    public void compact() {
        int reclaimed = 0;
        while (true) {
            UUID head = orderedTokenQueue.peek();
            if (head == null) break;                    // queue empty
            if (tokenToSnapshot.containsKey(head)) break; // head is live -> stop
            // head is a tombstone -> remove it
            orderedTokenQueue.poll();
            reclaimed++;
        }
        if (reclaimed > 0) log.debug("compact: reclaimed {} tombstone(s)", reclaimed);
    }


    // Helper types
    /**
         * Simple immutable pair representing a token and its Snapshot.
         * Returned by {@link #peekAll()}.
         */
        public record TokenSnapshot(UUID token, Snapshot snapshot) {
            public TokenSnapshot(UUID token, Snapshot snapshot) {
                this.token = Objects.requireNonNull(token, "token");
                this.snapshot = Objects.requireNonNull(snapshot, "snapshot");
            }

            @Override
            public String toString() {
                return STR."TokenSnapshot{\{token}, entityId=\{snapshot.entityId()}}";
            }
        }
}
