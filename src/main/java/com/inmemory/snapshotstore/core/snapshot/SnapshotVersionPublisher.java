package com.inmemory.snapshotstore.core.snapshot;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.atomic.AtomicLong;

/**
 * SnapshotVersionPublisher
 * ------------------------
 *
 * <p><b>Why this class exists:</b><br>
 * This component acts as the *visibility gatekeeper* for the snapshot store.
 * Commit operations install per-shard candidate maps first, but the system exposes
 * a new version to readers only after performing a successful atomic CAS on this value.
 *
 * <p><b>What it does:</b></p>
 * <ul>
 *     <li>Holds the globally-visible committed version.</li>
 *     <li>Allows committers to publish a new version using a single CAS operation.</li>
 *     <li>Ensures atomic, lock-free version advancement.</li>
 *     <li>Guarantees readers never observe partial or inconsistent state.</li>
 * </ul>
 *
 * <p><b>How it works:</b><br>
 * The publisher wraps an {@link AtomicLong}. Committers read the current committed version,
 * generate a new candidate version, and attempt:
 * <pre>
 *   committedVersion.compareAndSet(base, candidate)
 * </pre>
 * Only if CAS succeeds does the version become visible to all readers.
 *
 * This ensures:
 * <ul>
 *     <li>Strict monotonic versioning</li>
 *     <li>No intermediate states become visible</li>
 *     <li>No lock contention — pure lock-free concurrency</li>
 * </ul>
 *
 * <p><b>Trade-offs:</b></p>
 * - CAS may fail under contention (multiple concurrent commits).
 *   That's handled by retry/backoff logic in {@link SnapshotCommitCoordinator}.
 */
@SuppressWarnings("ClassCanBeRecord")
public final class SnapshotVersionPublisher {

    private static final Logger log = LoggerFactory.getLogger(SnapshotVersionPublisher.class);

    /**
     * The globally-visible committed version.
     * This represents the latest version of snapshot data that subscribers
     * are allowed to read. Writers (commit operations) attempt to CAS into this variable.
     */
    private final AtomicLong committedVersion;

    /**
     * Create a new publisher backed by a shared AtomicLong.
     * @param committedVersion the AtomicLong storing the globally_visible committed version.
     *                         Passed in by SnapshotServiceImpl so all components share the same reference.
     */
    public SnapshotVersionPublisher(AtomicLong committedVersion) {
        this.committedVersion = committedVersion;
    }




    /**
     * Attempt to publish a new committed version using CAS.
     *
     * <p><b>Parameters:</b></p>
     * - baseVersion: the expected current committed version
     * - newVersion: the next version the commit wants to publish
     *
     * <p><b>Behavior:</b></p>
     * - If committedVersion == baseVersion → CAS succeeds → newVersion becomes visible
     * - Otherwise CAS fails → another writer beat us; caller must retry or fallback
     *
     * @param baseVersion the version we expect to be currently published
     * @param newVersion the version we want to publish atomically
     * @return true if CAS succeeded and the new version is now globally visible
     */
    public boolean tryPublish(long baseVersion, long newVersion) {
        boolean success = committedVersion.compareAndSet(baseVersion, newVersion);

        if (success) {
            log.debug("SnapshotVersionPublisher: Published new version={} (base={})", newVersion, baseVersion);
        } else {
            log.debug("SnapshotVersionPublisher: CAS failed (expected base={}, actual={}) while publishing {}",
                    baseVersion, committedVersion.get(), newVersion);
        }

        return success;
    }





    /**
     * Return the currently visible committed version.
     *
     * <p>Used by readers and committers:</p>
     * - Readers → determine which version to fetch.
     * - Committers → read baseVersion before attempting CAS publish.
     *
     * @return the most recent committed version visible to subscribers
     */
    public long current() {
        long currentVersion = committedVersion.get();
        log.trace("SnapshotVersionPublisher: current committed version={}", currentVersion);
        return currentVersion;
    }
}
