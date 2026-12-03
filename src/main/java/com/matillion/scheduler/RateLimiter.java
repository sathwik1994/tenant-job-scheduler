package com.matillion.scheduler;

/**
 * Per-tenant admission control (C4).
 *
 * <p>Two methods rather than one, because the scheduler needs both halves of the question:
 * <ul>
 *   <li>{@link #tryAcquire} — "may this job run <em>now</em>?", consuming a permit if so;</li>
 *   <li>{@link #nextPermitAtNanos} — "if not, <em>when</em>?", so the dispatcher can block
 *       until that moment instead of polling.</li>
 * </ul>
 * A limiter exposing only {@code tryAcquire} forces the caller into a retry loop, which on a
 * test clock would spin forever because the clock only moves when the test moves it.
 *
 * <p>Implementations must be thread-safe: permits are consumed both by submitting threads
 * (the fast path) and by the dispatcher thread.
 */
public interface RateLimiter {

    /**
     * Consumes one permit for {@code tenant} if one is available at the current clock
     * reading.
     *
     * @return {@code true} iff a permit was consumed. Never blocks.
     */
    boolean tryAcquire(TenantId tenant);

    /**
     * @return the clock reading at which the next permit for {@code tenant} becomes
     *         available. A value less than or equal to the current reading means a permit
     *         is available now.
     */
    long nextPermitAtNanos(TenantId tenant);
}
