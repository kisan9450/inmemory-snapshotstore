package com.inmemory.snapshotstore.core.policy;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ThreadLocalRandom;

/**
 * Exponential backoff policy with bounded cap and jitter.
 *
 * <p><b>Why this class:</b> used by commit/retry logic to prevent tight retry loops and reduce
 * contention after transient failures (e.g. CAS publish collisions). Placed in its own class to
 * centralize tuning and make testing deterministic (Inject or mock timing if needed).</p>
 *
 * <p><b>What it does:</b> given a 1-based retry attempt number, it returns a backoff duration
 * in nanoseconds computed as:</p>
 * <pre>
 *   backoff = min(baseBackoffNanos * 2^(attempt-1), maxBackoffNanos) + jitter
 * </pre>
 * where {@code jitter} is a random value in [0, jitterFraction * cappedBackoff).
 *
 * <p><b>How it works (implementation notes):</b>
 * <ul>
 *   <li>Uses bit-shift for exponential multiplier (fast).</li>
 *   <li>Uses {@link Math#multiplyExact} and catches {@link ArithmeticException} to detect overflow and cap.</li>
 *   <li>Applies a small jitter (default 25% of the capped backoff) to reduce synchronized retries.</li>
 *   <li>Thread-safe and immutable — safe to use concurrently from multiple threads.</li>
 * </ul></p>
 *
 */
@SuppressWarnings("ClassCanBeRecord")
public final class BackoffPolicy {

    private static final Logger log = LoggerFactory.getLogger(BackoffPolicy.class);

    /**
     * Base (initial) backoff value in nanoseconds. On attempt=1 the raw backoff is baseBackoffNanos.
     */
    private final long baseBackoffNanos;

    /**
     * Maximum backoff value in nanoseconds (ceiling for exponential growth).
     */
    private final long maxBackoffNanos;

    /**
     * Fraction of capped backoff used as jitter range [0, jitterFraction * cappedBackoff).
     * For example 0.25 means up to 25% random additional jitter.
     */
    private final double jitterFraction;



    /**
     * Create a BackoffPolicy with default jitter (25%).
     *
     * @param baseBackoffNanos base backoff in nanos (must be > 0)
     * @param maxBackoffNanos  maximum backoff in nanos (must be >= baseBackoffNanos)
     */
    public BackoffPolicy(long baseBackoffNanos, long maxBackoffNanos) {
        this(baseBackoffNanos, maxBackoffNanos, 0.25d);
    }




    /**
     * Full constructor with explicit jitter fraction.
     *
     * @param baseBackoffNanos base backoff in nanos (must be > 0)
     * @param maxBackoffNanos  maximum backoff in nanos (must be >= baseBackoffNanos)
     * @param jitterFraction   fraction in (0.0, 1.0) representing max jitter proportion (e.g. 0.25 for 25%)
     */
    public BackoffPolicy(long baseBackoffNanos, long maxBackoffNanos, double jitterFraction) {
        if (baseBackoffNanos <= 0) throw new IllegalArgumentException("baseBackoffNanos must be > 0");
        if (maxBackoffNanos < baseBackoffNanos)
            throw new IllegalArgumentException("maxBackoffNanos must be >= baseBackoffNanos");
        if (!(jitterFraction >= 0.0 && jitterFraction <= 1.0))
            throw new IllegalArgumentException("jitterFraction must be between 0.0 and 1.0");

        this.baseBackoffNanos = baseBackoffNanos;
        this.maxBackoffNanos = maxBackoffNanos;
        this.jitterFraction = jitterFraction;

        log.debug("BackoffPolicy created: base={}ns, max={}ns, jitterFraction={}",
                baseBackoffNanos, maxBackoffNanos, jitterFraction);
    }




    /**
     * Compute exponential backoff with jitter.
     *
     * <p>Formula:</p>
     * <pre>
     *   multiplier = 2^(attempt-1)   // attempt is 1-based
     *   raw = baseBackoffNanos * multiplier
     *   capped = min(raw, maxBackoffNanos)
     *   jitter = randomLong(0, floor(capped * jitterFraction))
     *   return capped + jitter
     * </pre>
     *
     * <p>Notes:</p>
     * <ul>
     *   <li>Uses {@link Math#multiplyExact} to detect overflow of multiplication and cap to max if overflow.</li>
     *   <li>If {@code attempt &lt;= 0} it will be treated as attempt=1 (defensive: callers should be 1-based).</li>
     * </ul>
     *
     * @param attempt 1-based attempt number (1 => first retry)
     * @return backoff duration in nanoseconds (>= baseBackoffNanos and <= maxBackoffNanos + jitter)
     */
    public long computeBackoffNanos(int attempt) {
        // Defensive: treat non-positive attempts as first attempt
        int safeAttempt = Math.max(1, attempt);

        // Compute multiplier 2^(attempt-1) using shift (safe for reasonable attempt values)
        int shift = Math.max(0, safeAttempt - 1);
        long multiplier;
        if (shift >= 63) {
            // too large shift would overflow a long; treat as effectively infinite multiplier -> cap
            multiplier = Long.MAX_VALUE;
        } else {
            multiplier = 1L << shift;
        }

        long raw;
        try {
            // may throw ArithmeticException if multiplication overflows
            raw = Math.multiplyExact(baseBackoffNanos, multiplier);
        } catch (ArithmeticException ex) {
            // On overflow consider raw as beyond cap and set to maxBackoffNanos
            raw = maxBackoffNanos;
        }

        // Cap the raw backoff
        long capped = Math.min(raw, maxBackoffNanos);

        // Compute jitter (0 .. floor(capped * jitterFraction) - inclusive lower bound)
        long jitterBound = (jitterFraction > 0.0) ? (long) Math.floor(capped * jitterFraction) : 0L;
        long jitter = (jitterBound > 0L) ? ThreadLocalRandom.current().nextLong(jitterBound) : 0L;

        long result = capped + jitter;

        log.trace("computeBackoffNanos: attempt={}, multiplier={}, raw={}, capped={}, jitterBound={}, jitter={}, result={}",
                safeAttempt, multiplier, raw, capped, jitterBound, jitter, result);

        return result;
    }



    @Override
    public String toString() {
        return STR."BackoffPolicy{baseBackoffNanos=\{baseBackoffNanos}, maxBackoffNanos=\{maxBackoffNanos}, jitterFraction=\{jitterFraction}}";
    }
}
