package com.inmemory.snapshotstore.core.batch;

import com.inmemory.snapshotstore.model.Snapshot;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for BatchState (tokenized staging).
 *
 * These tests exercise:
 *  - offering snapshots into the batch
 *  - peeking the ordered token+snapshot view (non-destructive)
 *  - removing tokens (O(1) semantics) and verifying tombstone behavior
 *  - best-effort compaction of leading tombstones
 *  - lifecycle state transitions (OPEN -> ABORTED / COMMITTED)
 *
 * NOTE: This test matches the current BatchState API where removeAllByTokens(...) returns void
 * and the consequences are observed via peekAll()/compact() behavior.
 */
class BatchStateTest {

    private final ObjectMapper M = new ObjectMapper();

    /**
     * Verifies that:
     *  - offering a chunk yields ordered token snapshots from peekAll()
     *  - removing a token causes subsequent peekAll() to exclude that token's snapshot
     *
     * How it works:
     *  1) Offer two snapshots (x,y)
     *  2) peekAll() must return two TokenSnapshot entries in insertion order
     *  3) Remove the first token and verify only the second remains
     */
    @Test
    void offerPeekAndRemoveTokens() throws Exception {
        BatchState st = new BatchState();

        JsonNode p1 = M.readTree("{\"a\":1}");
        JsonNode p2 = M.readTree("{\"b\":2}");

        // Offer two snapshots as a chunk
        st.offerAll(List.of(
                new Snapshot("x", Instant.now(), p1),
                new Snapshot("y", Instant.now(), p2)
        ));

        // Non-destructive peek should preserve insertion order (x then y)
        var list = st.peekAll();
        assertEquals(2, list.size(), "peekAll should return both snapshots in insertion order");

        UUID firstToken = list.get(0).token();
        UUID secondToken = list.get(1).token();

        // Remove the first token. Current API returns void — we assert behavior by peeking.
        st.removeAllByTokens(List.of(firstToken));

        // After removal, peekAll should return only the remaining (second) snapshot
        var after = st.peekAll();
        assertEquals(1, after.size(), "after removing first token, only one live snapshot should remain");
        assertEquals(secondToken, after.getFirst().token(), "remaining token must be the second token originally inserted");
    }

    /**
     * Tests tombstone behavior and compact():
     *
     * Behavior:
     *  - removeAllByTokens leaves a tombstone in the internal queue (queue entry still present but map entry removed)
     *  - compact() is a best-effort operation that cleans leading tombstones from the queue
     *
     * This test:
     *  1) Offers one snapshot, removes it (leaving a tombstone)
     *  2) Ensures peekAll() is empty (no live entries)
     *  3) Calls compact() and ensures no exceptions and peekAll() stays empty
     */
    @Test
    void compactRemovesTombstones() throws Exception {
        BatchState st = new BatchState();

        JsonNode p = M.readTree("{\"v\":1}");
        st.offerAll(List.of(new Snapshot("a", Instant.now(), p)));

        // confirm there is at least one token to start with
        var list = st.peekAll();
        assertFalse(list.isEmpty(), "initial peekAll must show the offered snapshot");

        UUID token = list.getFirst().token();

        // Remove token; implementation leaves a tombstone in the tokensQueue
        st.removeAllByTokens(List.of(token));

        // After removal, there should be no live entries
        assertTrue(st.peekAll().isEmpty(), "after removeAllByTokens, peekAll should not return live snapshots");

        // compact should remove leading tombstones from the queue (best-effort) and not throw
        st.compact();

        // Confirm peekAll remains empty (no live entries) after compaction
        assertTrue(st.peekAll().isEmpty(), "peekAll should remain empty after compact");
    }

    /**
     * Validates lifecycle state transitions for the batch:
     *  - initial state is OPEN
     *  - OPEN -> ABORTED should succeed
     *  - trying OPEN -> COMMITTED after ABORTED must fail (compare-and-set semantics)
     *
     * This tests the atomic status update helper trySetStatus(expect, update).
     */
    @Test
    void lifecycleStatusTransitions() {
        BatchState st = new BatchState();

        // initial lifecycle state must be OPEN
        assertEquals(BatchState.Status.OPEN, st.getStatus(), "initial status must be OPEN");

        // transition OPEN -> ABORTED should succeed
        boolean ok = st.trySetStatus(BatchState.Status.OPEN, BatchState.Status.ABORTED);
        assertTrue(ok, "OPEN->ABORTED transition should succeed");
        assertEquals(BatchState.Status.ABORTED, st.getStatus(), "status must now be ABORTED");

        // Since current is ABORTED, trying OPEN->COMMITTED should fail (CAS semantics)
        boolean fail = st.trySetStatus(BatchState.Status.OPEN, BatchState.Status.COMMITTED);
        assertFalse(fail, "transition OPEN->COMMITTED must fail when current state is not OPEN");
    }
}
