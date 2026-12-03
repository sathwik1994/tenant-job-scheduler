package com.matillion.scheduler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** The limiter in isolation, so a limiter bug cannot hide behind a scheduler bug. */
@DisplayName("Token bucket rate limiter")
class TokenBucketRateLimiterTest {

    private static final TenantId A = TenantId.of("A");
    private static final TenantId B = TenantId.of("B");

    private final FakeClock clock = new FakeClock();

    private RateLimiter limiterFor(Map<TenantId, RateLimit> limits) {
        return new TokenBucketRateLimiter(clock, limits);
    }

    private int drain(RateLimiter limiter, TenantId tenant) {
        int granted = 0;
        while (limiter.tryAcquire(tenant)) {
            granted++;
            if (granted > 10_000) {
                throw new AssertionError("limiter is granting without limit");
            }
        }
        return granted;
    }

    @Test
    @DisplayName("a fresh bucket grants exactly its burst and no more")
    void burstIsExact() {
        RateLimiter limiter = limiterFor(Map.of(A, RateLimit.perSecond(10)));
        assertEquals(10, drain(limiter, A));
    }

    @Test
    @DisplayName("refill is proportional to elapsed time, not granted in whole buckets")
    void refillsProportionally() {
        RateLimiter limiter = limiterFor(Map.of(A, RateLimit.perSecond(10)));
        drain(limiter, A);

        clock.advanceMillis(99);
        assertFalse(limiter.tryAcquire(A), "99ms is one millisecond short of a permit");

        clock.advanceMillis(1);
        assertTrue(limiter.tryAcquire(A), "100ms is exactly one permit at 10/s");
        assertFalse(limiter.tryAcquire(A), "and only one");

        clock.advanceMillis(350);
        assertEquals(3, drain(limiter, A), "350ms buys three whole permits");
    }

    @Test
    @DisplayName("an idle bucket banks credit up to its burst and no further")
    void idleCreditIsCappedAtBurst() {
        RateLimiter limiter = limiterFor(Map.of(A, RateLimit.perSecond(10)));
        drain(limiter, A);

        // An hour of idleness is worth 36,000 permits at 10/s; the burst must cap it at 10.
        clock.advance(Duration.ofHours(1));
        assertEquals(10, drain(limiter, A));
    }

    @Test
    @DisplayName("nextPermitAtNanos reports when, not just whether")
    void reportsWhenTheNextPermitArrives() {
        RateLimiter limiter = limiterFor(Map.of(A, RateLimit.perSecond(10)));

        assertTrue(limiter.nextPermitAtNanos(A) <= clock.nanoTime(),
                "an untouched bucket is available now");

        drain(limiter, A);
        assertEquals(Duration.ofMillis(100).toNanos(), limiter.nextPermitAtNanos(A),
                "the next permit at 10/s is 100ms away");

        clock.advanceMillis(100);
        assertTrue(limiter.nextPermitAtNanos(A) <= clock.nanoTime());
    }

    @Test
    @DisplayName("buckets are per tenant")
    void bucketsAreIndependent() {
        RateLimiter limiter = limiterFor(Map.of(A, RateLimit.perSecond(10), B, RateLimit.perSecond(3)));

        assertEquals(10, drain(limiter, A));
        assertEquals(3, drain(limiter, B), "B's allowance is untouched by A exhausting its own");
    }

    @Test
    @DisplayName("burst can be configured independently of the sustained rate")
    void burstIsSeparateFromRate() {
        // 100/s sustained but only 5 in hand at any moment: the shape a single
        // permits-per-second number cannot express.
        RateLimiter limiter = limiterFor(Map.of(A, RateLimit.perSecond(100, 5)));

        assertEquals(5, drain(limiter, A));
        clock.advanceMillis(10);
        assertEquals(1, drain(limiter, A), "100/s is one permit per 10ms");
    }

    @Test
    @DisplayName("sub-second intervals work: 60/min is one per second, not a burst of 60 every minute")
    void supportsIntervalsOtherThanOneSecond() {
        RateLimiter limiter = limiterFor(Map.of(
                A, new RateLimit(60, Duration.ofMinutes(1).toNanos(), 1)));

        assertEquals(1, drain(limiter, A));
        clock.advanceSeconds(1);
        assertEquals(1, drain(limiter, A));
    }

    @Test
    @DisplayName("an unconfigured tenant is rejected rather than silently given a free pass")
    void unknownTenantIsRejected() {
        RateLimiter limiter = limiterFor(Map.of(A, RateLimit.perSecond(10)));
        assertThrows(IllegalArgumentException.class, () -> limiter.tryAcquire(B));
    }

    @Test
    @DisplayName("concurrent callers cannot between them acquire more than the burst")
    void concurrentAcquireNeverOverGrants() throws Exception {
        int threads = 16;
        int burst = 50;
        RateLimiter limiter = limiterFor(Map.of(A, RateLimit.perSecond(burst)));

        AtomicInteger granted = new AtomicInteger();
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);

        for (int i = 0; i < threads; i++) {
            Thread thread = new Thread(() -> {
                try {
                    start.await();
                    for (int attempt = 0; attempt < 100; attempt++) {
                        if (limiter.tryAcquire(A)) {
                            granted.incrementAndGet();
                        }
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    done.countDown();
                }
            }, "acquirer-" + i);
            thread.setDaemon(true);
            thread.start();
        }

        start.countDown();
        assertTrue(done.await(10, TimeUnit.SECONDS), "acquirers did not finish");

        // 1600 attempts, all at t=0 on a frozen clock, against a burst of 50. A
        // read-modify-write that was not atomic would over-grant here.
        assertEquals(burst, granted.get());
    }
}
