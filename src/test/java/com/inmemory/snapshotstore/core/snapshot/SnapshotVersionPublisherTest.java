package com.inmemory.snapshotstore.core.snapshot;

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for {@link SnapshotVersionPublisher}.
 *
 * This class verifies the correctness of the version publish mechanism,
 * which is implemented using a compare-and-set (CAS) primitive.
 *
 * The committed version is stored inside an AtomicLong; writers publish
 * a new version only if the expected base version matches the current one.
 *
 * Tested behaviors:
 *  1. Successful CAS publish when base matches.
 *  2. CAS failure when base does NOT match.
 *  3. The committed version is updated only on successful CAS.
 */
class SnapshotVersionPublisherTest {

    /**
     * Validates that tryPublish behaves exactly like a CAS:
     *  - Succeeds when the base version matches the committed version.
     *  - Fails when the base does not match.
     *  - Committed version changes only on success.
     */
    @Test
    void tryPublishWorksAsCAS() {
        // Underlying shared atomic version value
        AtomicLong committed = new AtomicLong(0L);

        // Publisher wrapper
        SnapshotVersionPublisher pub = new SnapshotVersionPublisher(committed);

        // ----- CASE 1: Correct base => publish succeeds -----
        // Attempt to publish candidateVersion=1 when baseVersion=0
        boolean ok1 = pub.tryPublish(0L, 1L);
        assertTrue(ok1, "CAS should succeed when base version matches committed");
        assertEquals(1L, pub.current(), "Committed version must update to new value");

        // ----- CASE 2: Wrong base => publish fails -----
        // Now committed=1, but we claim baseVersion=0
        boolean okWrong = pub.tryPublish(0L, 2L);
        assertFalse(okWrong, "CAS should fail when base version does NOT match committed");
        assertEquals(1L, pub.current(), "Committed version must remain unchanged on CAS failure");

        // ----- CASE 3: Correct base again => publish succeeds -----
        boolean ok2 = pub.tryPublish(1L, 3L);
        assertTrue(ok2, "CAS should succeed again when correct base version supplied");
        assertEquals(3L, pub.current(), "Committed version must advance to 3");
    }
}
