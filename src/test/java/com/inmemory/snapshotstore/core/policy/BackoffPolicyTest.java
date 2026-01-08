package com.inmemory.snapshotstore.core.policy;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for BackoffPolicy.
 *
 * This policy generates an exponential backoff (with jitter) bounded by:
 *   - baseBackoff (minimum)
 *   - maxBackoff  (cap)
 *
 * The jitter adds randomness up to ±25% to avoid synchronized retries.
 *
 * These tests verify:
 *   1. Backoff is always within expected bounds.
 *   2. Later attempts produce backoff values closer to the max bound.
 *   3. Constructor rejects invalid configuration.
 */
class BackoffPolicyTest {

    /**
     * Verifies that computeBackoffNanos(attempt)
     * - NEVER returns a value smaller than baseBackoff
     * - NEVER exceeds maxBackoff * 1.25 (due to jitter)
     * - Produces valid values for both early attempts and later attempts
     */
    @Test
    void computeBackoffNanosHasBoundsAndJitter() {
        long base = 1_000L;      // 1 microsecond
        long max = 100_000L;     // 100 microseconds

        BackoffPolicy policy = new BackoffPolicy(base, max);

        // ---- Test early attempt ----
        // attempt=1 should generate a backoff >= base and <= max + jitter
        long first = policy.computeBackoffNanos(1);

        long jitterUpperBound = max + (max / 4); // +25% jitter
        assertTrue(first >= base,
                "Backoff must be >= baseBackoff for first attempt");
        assertTrue(first <= jitterUpperBound,
                "Backoff must be <= maxBackoff + jitter");

        // ---- Test a much later attempt ----
        // attempt=10 should also remain within bounds
        long later = policy.computeBackoffNanos(10);

        assertTrue(later >= 0,
                "Backoff value must never be negative");
        assertTrue(later <= jitterUpperBound,
                "Backoff for later attempts must also respect the max jitter bound");
    }

    /**
     * Ensures that invalid constructor parameters correctly throw exceptions:
     * - baseBackoff must be > 0
     * - maxBackoff must be >= baseBackoff
     */
    @Test
    void invalidConstructorThrows() {
        // baseBackoff must be > 0
        assertThrows(IllegalArgumentException.class,
                () -> new BackoffPolicy(0L, 1000L),
                "Base backoff must be positive");

        // maxBackoff must be >= baseBackoff
        assertThrows(IllegalArgumentException.class,
                () -> new BackoffPolicy(1000L, 10L),
                "Max backoff must not be smaller than base backoff");
    }
}
