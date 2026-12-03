package com.matillion.scheduler;

import java.util.concurrent.TimeUnit;

/**
 * A rate expressed as "{@code permitsPerInterval} per {@code interval}, bursting up to
 * {@code burst}".
 *
 * <p>Modelled as a value type rather than a bare {@code double} permits-per-second so that
 * burst size is an explicit, independently configurable dimension. The brief's "10/s allows
 * a burst of 10, then refills 10 per second" is the default shape — burst equal to the
 * per-second rate — but a tenant allowed 100/s with a burst of 10 is a different and
 * perfectly reasonable policy, and a single number cannot express it.
 */
public record RateLimit(long permits, long perNanos, long burst) {

    public RateLimit {
        if (permits <= 0) {
            throw new IllegalArgumentException("permits must be positive, got " + permits);
        }
        if (perNanos <= 0) {
            throw new IllegalArgumentException("interval must be positive, got " + perNanos + "ns");
        }
        if (burst <= 0) {
            throw new IllegalArgumentException("burst must be positive, got " + burst);
        }
    }

    /** {@code n} permits per second, bursting up to {@code n}. The brief's "n/s". */
    public static RateLimit perSecond(long n) {
        return new RateLimit(n, TimeUnit.SECONDS.toNanos(1), n);
    }

    /** {@code n} permits per second, bursting up to {@code burst}. */
    public static RateLimit perSecond(long n, long burst) {
        return new RateLimit(n, TimeUnit.SECONDS.toNanos(1), burst);
    }

    /**
     * @return the minimum spacing between consecutive permits once the burst allowance is
     *         exhausted, in nanoseconds.
     */
    public long intervalNanos() {
        return perNanos / permits;
    }

    @Override
    public String toString() {
        return permits + "/" + perNanos + "ns (burst " + burst + ")";
    }
}
