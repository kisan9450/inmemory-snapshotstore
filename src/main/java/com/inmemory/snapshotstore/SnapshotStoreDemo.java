package com.inmemory.snapshotstore;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.inmemory.snapshotstore.api.SnapshotService;
import com.inmemory.snapshotstore.model.Snapshot;
import com.inmemory.snapshotstore.service.SnapshotServiceImpl;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;

/**
 * SnapshotStoreDemo  - I'm adding this class for quick demo of assignment solution.
 * This demo class should be removed when we are proceeding for production.
 *
 * <p>Rich demo application that exercises the in-memory MVCC snapshot store end-to-end.
 * It is intended to be used in interviews or local demos to show:
 *  - atomic batch commits (no partial visibility)
 *  - abort semantics
 *  - tolerance to out-of-order calls
 *  - readers not seeing uncommitted data even when uploads are ongoing
 *  - timestamp-based conflict resolution (timestamp wins)
 *  - intra-batch conflict resolution (multiple snapshots for same entity inside the same batch)
 *  - concurrent commit contention to exercise optimistic CAS retry logic</p>
 *
 * <p>Usage: run main() — it will create a local {@link SnapshotServiceImpl} and execute scenarios.</p>
 */
public final class SnapshotStoreDemo {
    private static final Logger log = LoggerFactory.getLogger(SnapshotStoreDemo.class);

    // Pretty JSON for logging
    private static final ObjectMapper mapper = new ObjectMapper()
            .enable(SerializationFeature.INDENT_OUTPUT);

    private SnapshotStoreDemo() { /* utility class */ }

    public static void main(String[] args) throws Exception {
        log.info("=== In-memory Snapshot Store Demo (MVCC) ===");

        // Create a tuned service: 64 shards, keep last 4 versions (small for demo verification)
        SnapshotService svc = new SnapshotServiceImpl(64, 4);

        // Run scenarios one by one (order chosen to build on prior state where helpful)
        atomicCommitScenario(svc);
//        abortBatchScenario(svc);
//        outOfOrderCallsScenario(svc);
//        concurrentReadDuringUploadScenario(svc);
//        timestampWinsScenario(svc);
//        inBatchConflictScenario(svc);
//        concurrentCommitContentionScenario(svc);

        log.info("=== Demo finished ===");
    }




    // ------------------------------
    // Scenario 1: Atomic commit
    // ------------------------------
    /**
     * WHAT: Upload two snapshots in a single batch and commit the batch.
     * EXPECTATION: Before commit readers should NOT see any of the staged snapshots.
     *              After commit both snapshots must be visible atomically.
     * WHY THIS MATTERS: Demonstrates atomic visibility — no partial results.
     */
    private static void atomicCommitScenario(SnapshotService svc) throws Exception {
        log.info("<------------------------------------------------------------------>");
        log.info("---- Scenario: atomicCommitScenario started ------------------------");

        UUID batch = svc.beginBatch();
        log.info("Started batch: {}", batch);

        JsonNode p1 = mapper.readTree("{\"v\":1}");
        JsonNode p2 = mapper.readTree("{\"v\":2}");

        // Upload two snapshots in same chunk
        svc.uploadChunk(batch, List.of(
                new Snapshot("A", Instant.now(), p1),
                new Snapshot("B", Instant.now(), p2)
        ));
        log.info("Uploaded chunk with 2 snapshots to batch {}", batch);

        // Before commit, readers should not see the data
        Optional<Snapshot> preA = svc.getLatestSnapshot("A");
        log.info("Before commit: snapshot for A present? {}", preA.isPresent());

        svc.finalizeBatch(batch, true);
        log.info("Committed batch: {}", batch);

        // After commit, both snapshots must be visible
        Optional<Snapshot> postA = svc.getLatestSnapshot("A");
        Optional<Snapshot> postB = svc.getLatestSnapshot("B");
        log.info("After commit: A present? {}, B present? {}", postA.isPresent(), postB.isPresent());
        postA.ifPresent(s -> log.info("  A -> timestamp: {}, payload: {}", s.timestamp(), pretty(s.data())));
        postB.ifPresent(s -> log.info("  B -> timestamp: {}, payload: {}", s.timestamp(), pretty(s.data())));

        log.info("---- Scenario: atomicCommitScenario completed-----------------------");
        log.info("<--------------------------------------------------->");
    }



    // ------------------------------
    // Scenario 2: Abort batch
    // ------------------------------
    /**
     * WHAT: Upload a snapshot then abort the batch.
     * EXPECTATION: Aborted snapshots must NOT be visible to readers.
     * WHY THIS MATTERS: Validates abort semantics and idempotent safety of finalizeBatch(false).
     */
    private static void abortBatchScenario(SnapshotService svc) throws Exception {
        log.info("---- Scenario: abortBatchScenario started ---------------------------------");

        UUID batch = svc.beginBatch();
        log.info(" Started batch : {}", batch);

        JsonNode p1 = mapper.readTree("{\"x\":10}");
        svc.uploadChunk(batch, List.of(new Snapshot("C", Instant.now(), p1)));
        log.info("Uploaded snapshot for C to batch {}", batch);

        // Abort the batch
        svc.finalizeBatch(batch, false);
        log.info("Aborted batch {}", batch);

        // Reader should not see the aborted snapshot
        Optional<Snapshot> c = svc.getLatestSnapshot("C");
        log.info("After abort: snapshot for C present? {}", c.isPresent());

        log.info("---- Scenario: abortBatchScenario completed --------------------------");
        log.info("<-------------------------------------------------->");
    }




    // ------------------------------
    // Scenario 3: Out-of-order / invalid calls tolerated
    // ------------------------------
    /**
     * WHAT: Call uploadChunk with a random/unknown batch id and commit an empty batch.
     * EXPECTATION: Service should either throw a clear IllegalArgumentException for unknown batches
     *              and must allow commit of an empty batch without errors.
     * WHY THIS MATTERS: Demonstrates robustness against bad client usage and idempotency of finalize.
     */
    private static void outOfOrderCallsScenario(SnapshotService svc) throws Exception {
        log.info("---- Scenario: outOfOrderCallsScenario started-----------------------------");

        UUID batch = UUID.randomUUID(); // never began this batch
        log.info("Using random batch id (not begun): {}", batch);

        try {
            svc.uploadChunk(batch, List.of(new Snapshot("X", Instant.now(), mapper.readTree("{\"n\":1}"))));
            log.warn("uploadChunk on non-existent batch did NOT throw (implementation handled gracefully)");
        } catch (IllegalArgumentException ex) {
            log.info("uploadChunk on unknown batch correctly threw IllegalArgumentException");
        }

        // Begin and immediately finalize (commit) without uploading any chunk
        UUID batch2 = svc.beginBatch();
        log.info("Started batch {} then committing without uploads", batch2);
        svc.finalizeBatch(batch2, true);
        log.info("Committed empty batch {} (no-op)", batch2);

        log.info("---- Scenario: outOfOrderCallsScenario completed--------------------------");
        log.info("<----------------------------------------------------->");
    }



    // ------------------------------
    // Scenario 4: Concurrent reads while upload in progress
    // ------------------------------
    /**
     * WHAT: Run multiple producers uploading chunks into the same batch concurrently
     *       while readers poll for snapshots.
     * EXPECTATION: Readers must NOT observe any of the staged snapshots until the batch is committed.
     * WHY THIS MATTERS: Validates that read path is isolation-safe and does not see uncommitted state;
     *                  shows non-blocking reads during heavy write activity.
     */
    private static void concurrentReadDuringUploadScenario(SnapshotService svc) throws Exception {
        log.info("---- Scenario: concurrentReadDuringUploadScenario started -----------------------");

        UUID batch = svc.beginBatch();
        log.info(" Started batch  : {}", batch);

        int producers = 4;
        int chunksPerProducer = 5;
        int perChunk = 50;
        ExecutorService ex = Executors.newFixedThreadPool(producers + 2);

        try {
            // producer task: upload many small chunks concurrently to same batch // 1000 snapshots
            Runnable producer = () -> {
                try {
                    for (int c = 0; c < chunksPerProducer; c++) {
                        List<Snapshot> snaps = new ArrayList<>();
                        int base = c * perChunk;
                        for (int i = 0; i < perChunk; i++) {
                            String id = "R-" + (base + i);
                            JsonNode payload = mapper.readTree("{\"val\":" + (base + i) + "}");
                            snaps.add(new Snapshot(id, Instant.now(), payload));
                        }
                        svc.uploadChunk(batch, snaps);
                        log.debug("Producer uploaded chunk size={} to batch {}", snaps.size(), batch);
                        Thread.sleep(10); // small pause
                    }
                } catch (Exception e) {
                    log.error("Producer failed", e);
                }
            };

            // start producers
            for (int p = 0; p < producers; p++) ex.submit(producer);

            // reader task: poll for a short time while upload in progress
            Callable<Integer> reader = () -> {
                int seen = 0;
                long end = System.currentTimeMillis() + 500; // poll for 500ms
                while (System.currentTimeMillis() < end) {
                    String id = STR."R-\{ThreadLocalRandom.current().nextInt(0, chunksPerProducer * perChunk)}";
                    Optional<Snapshot> s = svc.getLatestSnapshot(id);
                    if (s.isPresent()) seen++;
                    Thread.sleep(5);
                }
                return seen;
            };

            Future<Integer> r1 = ex.submit(reader);
            Future<Integer> r2 = ex.submit(reader);

            // wait for producers to finish uploading
            ex.shutdown();
            if (!ex.awaitTermination(5, TimeUnit.SECONDS)) {
                log.warn("Producers did not finish in time; forcing shutdown");
                ex.shutdownNow();
            }

            log.info("All producers finished uploading; now committing batch {}", batch);
            svc.finalizeBatch(batch, true);
            log.info("Committed batch {}", batch);

            int seen1 = r1.get();
            int seen2 = r2.get();
            log.info("Readers observed {} and {} snapshots during upload (should only see previously committed state)", seen1, seen2);

            // After commit, sample to verify many entries exist
            int found = 0;
            for (int i = 0; i < chunksPerProducer * perChunk; i += 37) {
                String id = "R-" + i;
                if (svc.getLatestSnapshot(id).isPresent()) found++;
            }
            log.info("{} sample snapshots present after commit (expected > 0)", found);

        } finally {
            if (!ex.isShutdown()) ex.shutdownNow();
        }

        log.info("---- Scenario: concurrentReadDuringUploadScenario completed ---------------------");
        log.info("<---------- ---------------------------------------------------->");
    }




    // ------------------------------
    // Scenario 5: Timestamp-based conflict resolution (timestamp wins)
    // ------------------------------
    /**
     * WHAT: Commit an older snapshot for entity T1, then commit a later timestamp for same entity.
     * EXPECTATION: Latest snapshot by timestamp must be returned by reads, regardless of arrival order.
     * WHY THIS MATTERS: Demonstrates timestamp-based merge semantics (safeguards against out-of-order events).
     */
    private static void timestampWinsScenario(SnapshotService svc) throws Exception {
        log.info("---- Scenario: timestampWinsScenario started -------------------------------");

        // commit an older snapshot first
        UUID batchOld = svc.beginBatch();
        Snapshot sOld = new Snapshot("T1", Instant.parse("2025-01-01T00:00:00Z"), mapper.readTree("{\"score\":10}"));
        svc.uploadChunk(batchOld, List.of(sOld));
        svc.finalizeBatch(batchOld, true);
        log.info("Committed older snapshot for T1 with ts={}", sOld.timestamp());

        // now commit a snapshot with a later timestamp for same entity
        UUID batchLater = svc.beginBatch();
        Snapshot sNew = new Snapshot("T1", Instant.parse("2025-12-01T12:00:00Z"), mapper.readTree("{\"score\":99}"));
        svc.uploadChunk(batchLater, List.of(sNew));
        svc.finalizeBatch(batchLater, true);
        log.info("Committed newer timestamp snapshot for T1 with ts={}", sNew.timestamp());

        // Now read T1 — should reflect the later timestamp value
        var res = svc.getLatestSnapshot("T1").orElseThrow(() -> new IllegalStateException("T1 missing"));
        log.info("Latest for T1 -> ts: {}, payload: {}", res.timestamp(), pretty(res.data()));

        log.info("---- Scenario: timestampWinsScenario completed -------------------------------");
        log.info("<------------------------------------------------->");
    }



    // ------------------------------
    // Scenario 6: Intra-batch conflicts (multiple snapshots for same entity in same batch)
    // ------------------------------
    /**
     * WHAT: Upload multiple snapshots for the same entity inside a single batch with different timestamps.
     * EXPECTATION: The merge performed during candidate install uses snapshot.timestamp to pick the winner;
     *              the final committed map should contain the snapshot with the latest timestamp.
     * WHY THIS MATTERS: Shows correctness of intra-batch merging logic and timestamp-based conflict resolution.
     */
    private static void inBatchConflictScenario(SnapshotService svc) throws Exception {
        log.info("---- Scenario: inBatchConflictScenario started ---------------------------------");

        UUID batch = svc.beginBatch();
        log.info("Started batch {}", batch);

        // Create three snapshots for same entity with different timestamps; latter timestamps should win during merge
        Snapshot t1 = new Snapshot("SAME", Instant.parse("2025-01-01T00:00:00Z"), mapper.readTree("{\"v\":1}"));
        Snapshot t2 = new Snapshot("SAME", Instant.parse("2025-06-01T00:00:00Z"), mapper.readTree("{\"v\":2}"));
        Snapshot t3 = new Snapshot("SAME", Instant.parse("2025-12-01T00:00:00Z"), mapper.readTree("{\"v\":3}"));

        // Upload in order that does NOT match timestamps to show merge correctness
        svc.uploadChunk(batch, List.of(t2, t1));
        svc.uploadChunk(batch, List.of(t3)); // latest timestamp arrives later in batch

        log.info("Uploaded three versions for SAME in same batch; committing...");
        svc.finalizeBatch(batch, true);

        var result = svc.getLatestSnapshot("SAME").orElseThrow();
        log.info("After commit SAME -> ts={}, payload={}", result.timestamp(), pretty(result.data()));
        // expected timestamp = t3.timestamp, payload v=3

        log.info("---- Scenario: inBatchConflictScenario completed ---------------------------------");
        log.info("<---------------------------------------------------->");
    }



    // ------------------------------
    // Scenario 7: Concurrent commits (contention) to exercise optimistic CAS retry logic
    // ------------------------------
    /**
     * WHAT: Launch many concurrent batches with overlapping keys to create CAS contention.
     * EXPECTATION: Some commits will succeed on first attempt, others may require retries or fallback;
     *              overall system must make progress (no deadlock) and some keys should be visible at the end.
     * WHY THIS MATTERS: Exercises the optimistic fast path, backoff, and hot-shard fallback logic under contention.
     */
    private static void concurrentCommitContentionScenario(SnapshotService svc) throws Exception {
        log.info("---- Scenario: concurrentCommitContentionScenario started -----------------------------");
        final int threads = 8;
        final int batchesPerThread = 6;
        final int snapshotsPerBatch = 20;

        ExecutorService ex = Executors.newFixedThreadPool(threads);
        List<Future<Integer>> futures = new ArrayList<>();

        try {
            for (int t = 0; t < threads; t++) {
                futures.add(ex.submit(() -> {
                    int committed = 0;
                    for (int b = 0; b < batchesPerThread; b++) {
                        UUID batch = svc.beginBatch();
                        List<Snapshot> snaps = new ArrayList<>();
                        // create overlapping keys among threads to increase contention
                        for (int s = 0; s < snapshotsPerBatch; s++) {
                            String id = "C-" + (s % 50); // modulus to force overlapping keys across batches
                            // Ensure thread name is quoted in JSON (fixes JsonParseException)
                            String threadName = Thread.currentThread().getName();
                            String json = "{\"thread\":\"" + escapeJsonString(threadName) + "\",\"seq\":" + s + "}";
                            Snapshot sn = new Snapshot(id, Instant.now(), mapper.readTree(json));
                            snaps.add(sn);
                        }
                        svc.uploadChunk(batch, snaps);
                        try {
                            svc.finalizeBatch(batch, true);
                            committed++;
                        } catch (Throwable exn) {
                            log.warn("Batch commit failed (may be due to retries exhaustion): {}", exn.getMessage());
                        }
                        // brief pause to increase interleaving
                        sleepMillis(5);
                    }
                    return committed;
                }));
            }

            // wait for all to finish
            for (Future<Integer> f : futures) {
                try {
                    int c = f.get(30, TimeUnit.SECONDS);
                    log.info("Thread committed {} batches", c);
                } catch (TimeoutException te) {
                    log.warn("A worker timed out waiting for commits");
                }
            }

            // After heavy concurrent commits, verify some keys exist
            int hits = 0;
            for (int i = 0; i < 50; i++) {
                if (svc.getLatestSnapshot("C-" + i).isPresent()) hits++;
            }
            log.info("After concurrent commits, {} of 50 sample keys have snapshots", hits);

        } finally {
            ex.shutdownNow();
        }

        log.info("---- Scenario: concurrentCommitContentionScenario completed ----------------------------");
        log.info("<-------------------------------------------------------------->");
    }

    // ------------------------------
    // Helpers
    // ------------------------------
    private static String pretty(JsonNode node) {
        try {
            return mapper.writeValueAsString(node);
        } catch (Exception e) {
            return node.toString();
        }
    }

    private static void sleepMillis(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Minimal JSON string escaper for values inserted into handcrafted JSON snippets.
     * We only need to handle quotes and backslashes for the demo; for production use a real JSON builder.
     */
    private static String escapeJsonString(String in) {
        if (in == null || in.isEmpty()) return "";
        return in.replace("\\", "\\\\").replace("\"", "\\\"");
    }
}
