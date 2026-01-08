package com.inmemory.snapshotstore.api.publisher;

import com.inmemory.snapshotstore.model.Snapshot;

import java.util.List;
import java.util.UUID;

/**
 * SnapshotPublisher
 * ------------------
 * <p><b>Why this interface exists:</b>
 * Defines the minimal contract required for any producer that wants to publish
 * batches of snapshots into the in-memory snapshot store. It intentionally exposes
 * only three operations to keep the publishing lifecycle simple, predictable, and safe.</p>
 *
 * <p><b>What it does:</b>
 * <ul>
 *   <li>Allows a client to start a new batch (returns a batchId).</li>
 *   <li>Allows uploading snapshots in chunked form for scalability.</li>
 *   <li>Allows the client to finalize the batch by committing or aborting it.</li>
 * </ul></p>
 *
 * <p><b>How publishers use this contract:</b>
 * <ol>
 *   <li>Call {@link #beginBatch()} to obtain a unique batch identifier.</li>
 *   <li>Call {@link #uploadChunk(UUID, List)} one or more times to stage snapshots.</li>
 *   <li>Call {@link #finalizeBatch(UUID, boolean)} to atomically commit or
 *       discard the entire batch.</li>
 * </ol>
 *
 * <p><b>Why this API is intentionally small:</b>
 * - Producers should not be able to peek at staged snapshots (write-only access).<br>
 * - Publishers should not manipulate internal storage formats.<br>
 * - All complexity (sharding, backoff, fallback paths, versioning) is handled in the service implementation.</p>
 *
 * <p><b>Thread-safety expectations:</b>
 * - Implementations must be thread-safe.<br>
 * - Multiple producers may publish concurrently.</p>
 */
public interface SnapshotPublisher {

    /**
     * Begin a new publishing batch.
     * <p>Lifecycle: beginBatch → uploadChunk*(0...N) → finalizeBatch(commit|abort).</p>
     * @return a newly generated {@link UUID} representing an isolated batch context
     */
    UUID beginBatch();


    /**
     * Upload a chunk of snapshots for the given batch.
     *
     * <p><b>Behavioral rules:</b></p>
     * <ul>
     *   <li>Chunk size should be limited by the publisher (typically ≤ 1000 snapshots).</li>
     *   <li>An empty chunk is treated as a no-op.</li>
     *   <li>If the batch does not exist, an IllegalArgumentException is thrown.</li>
     *   <li>If the batch is no longer OPEN (e.g., already committed or aborted), chunks are ignored.</li>
     * </ul>
     *
     * @param batchId identifier returned from {@link #beginBatch()}
     * @param chunk list of snapshots to upload (non-null; may be empty)
     * @throws IllegalArgumentException if the batchId is unknown to the implementation
     */
    void uploadChunk(UUID batchId, List<Snapshot> chunk);



    /**
     * Finalize the batch.
     *
     * <p><b>Commit semantics:</b></p>
     * <ul>
     *   <li>If {@code commit == true}, the batch is atomically published.</li>
     *   <li>If {@code commit == false}, all staged snapshots are discarded.</li>
     *   <li>Idempotent: calling finalizeBatch multiple times on the same batch
     *       should not cause inconsistent state.</li>
     * </ul>
     *
     * @param batchId the identifier of the batch to finalize
     * @param commit  {@code true} to commit, {@code false} to abort
     */
    void finalizeBatch(UUID batchId, boolean commit);
}
