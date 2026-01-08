package com.inmemory.snapshotstore.api;

import com.inmemory.snapshotstore.api.publisher.SnapshotPublisher;
import com.inmemory.snapshotstore.api.subscriber.SnapshotSubscriber;

/**
 * SnapshotService
 * ----------------
 * <p><b>Why this interface exists:</b>
 * Acts as a unified, convenience façade for in-process components that require
 * both publishing (producer-side) and reading (subscriber-side) capabilities from
 * the in-memory snapshot store.</p>
 *
 * <p>This interface does not add new operations. Instead, it composes:</p>
 * <ul>
 *   <li>{@link SnapshotPublisher} – write-side batch lifecycle API (begin, upload, commit/abort)</li>
 *   <li>{@link SnapshotSubscriber} – read-side API for retrieving committed snapshots</li>
 * </ul>
 *
 * <p><b>Design intent:</b></p>
 * <ul>
 *   <li>Provides a single type for clients that both publish and consume snapshots.</li>
 *   <li>Supports Interface Segregation Principle (ISP): callers that only need publishing
 *       or only consuming can depend on the smaller interfaces.</li>
 *   <li>Keeps the system flexible: distributed deployments may separate publishers and subscribers,
 *       while in-process pipelines can simply use SnapshotService.</li>
 * </ul>
 *
 * <p><b>Thread-safety expectations:</b></p>
 * Implementations must be thread-safe and support concurrent publishers and subscribers without blocking
 * reads or breaking visibility guarantees.</p>
 *
 */
public interface SnapshotService extends SnapshotPublisher, SnapshotSubscriber {

}