package com.matillion.scheduler;

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A keyed token bucket: each tenant gets an independent bucket that holds up to
 * {@code burst} permits and refills at the configured rate.
 *
 * <h2>Why no background refill thread</h2>
 * A thread that tops up every bucket on a timer would be a second source of truth for time,
 * would not work under a test clock, and would cost a thread plus a wakeup per tick whether
 * or not anyone is asking. Instead the bucket is <em>virtual</em>: nothing is stored per
 * permit and nothing is refilled. Each tenant's entire state is one {@code long}.
 *
 * <h2>The one long</h2>
 * {@code tat} ("theoretical arrival time") is the clock reading at which the bucket would
 * next be completely empty if every permit issued so far had been spaced out at the
 * sustained rate. The distance that {@code tat} runs ahead of now <em>is</em> the debt the
 * tenant has taken on:
 * <pre>
 *   interval  = how far apart permits must be at the sustained rate (1s / 10 = 100ms for 10/s)
 *   threshold = (burst - 1) * interval     // the most debt a full burst may accrue
 *
 *   tryAcquire(now):
 *       tat = max(tat, now)                // an idle bucket cannot bank unlimited credit
 *       if (tat - now > threshold) reject  // debt would exceed the burst allowance
 *       tat = tat + interval               // take the permit, add one interval of debt
 * </pre>
 * This is the GCRA (generic cell rate algorithm) formulation of a token bucket. It is exact
 * integer arithmetic, so "10/s" admits exactly ten jobs and not nine or eleven — a
 * {@code tokens += elapsed * rate / 1e9} float formulation drifts, and an assertion of
 * "exactly 10" is precisely what the brief's Example 1 makes.
 *
 * <h2>Thread safety</h2>
 * Permits are consumed concurrently by submitting threads and by the dispatcher, so the
 * update is a compare-and-set retry loop on the tenant's {@code tat}. No lock is taken: the
 * critical section is a single word update, and under contention a CAS retry is cheaper than
 * parking. A losing thread re-reads the clock, so it cannot be granted a permit based on a
 * stale time.
 */
public final class TokenBucketRateLimiter implements RateLimiter {

    private final Clock clock;
    private final Map<TenantId, RateLimit> limits;
    private final Map<TenantId, AtomicLong> theoreticalArrivalTimes = new ConcurrentHashMap<>();

    public TokenBucketRateLimiter(Clock clock, Map<TenantId, RateLimit> limits) {
        this.clock = Objects.requireNonNull(clock, "clock");
        this.limits = Map.copyOf(Objects.requireNonNull(limits, "limits"));
    }

    @Override
    public boolean tryAcquire(TenantId tenant) {
        RateLimit limit = limitFor(tenant);
        long interval = limit.intervalNanos();
        long threshold = (limit.burst() - 1) * interval;
        AtomicLong tatRef = tatRef(tenant);

        while (true) {
            long now = clock.nanoTime();
            long witnessed = tatRef.get();
            long tat = Math.max(witnessed, now);
            if (tat - now > threshold) {
                return false;
            }
            if (tatRef.compareAndSet(witnessed, tat + interval)) {
                return true;
            }
            // Lost the race to another consumer; re-read the clock and the state and retry.
        }
    }

    @Override
    public long nextPermitAtNanos(TenantId tenant) {
        RateLimit limit = limitFor(tenant);
        long threshold = (limit.burst() - 1) * limit.intervalNanos();
        // Solving "tat - now <= threshold" for now gives now >= tat - threshold.
        return tatRef(tenant).get() - threshold;
    }

    private RateLimit limitFor(TenantId tenant) {
        RateLimit limit = limits.get(Objects.requireNonNull(tenant, "tenant"));
        if (limit == null) {
            throw new IllegalArgumentException("no rate limit configured for tenant " + tenant);
        }
        return limit;
    }

    private AtomicLong tatRef(TenantId tenant) {
        // Long.MIN_VALUE/2 keeps a never-used bucket unambiguously "in the past" without
        // risking overflow in the tat - threshold subtraction above.
        return theoreticalArrivalTimes.computeIfAbsent(
                tenant, t -> new AtomicLong(Long.MIN_VALUE / 2));
    }
}
