package com.matillion.scheduler;

/**
 * The scheduler's only source of time (C2).
 *
 * <p>Exposes a <em>monotonic</em> nanosecond reading rather than a wall-clock
 * {@code Instant}: rate limiting measures elapsed time, and wall clocks jump backwards
 * (NTP correction, DST, a manual clock change). A backwards jump on a wall clock would
 * hand a tenant a free burst of permits.
 *
 * <p>The returned value has no meaning as an absolute date; only differences between two
 * readings from the same {@code Clock} are meaningful.
 */
public interface Clock {

    /** @return the current reading, in nanoseconds, from an arbitrary but fixed origin. */
    long nanoTime();

    /**
     * Registers a callback invoked (on the advancing thread) after this clock's time has
     * moved forward.
     *
     * <p>This exists so that a scheduler blocked until "the next permit is available at
     * t+500ms" can be woken by a test that jumps the clock, instead of waiting 500ms of
     * real time. A real clock advances on its own and never fires the callback; its
     * waiters rely on timed waits instead. A test clock fires from {@code advance()}.
     *
     * <p>Listeners must be cheap and non-blocking; they run while the advancing thread is
     * inside {@code advance()}.
     */
    default void addTimeListener(Runnable listener) {
        // No-op: a continuously advancing clock has no discrete advance event to report.
    }
}
