package com.matillion.scheduler;

import static com.matillion.scheduler.SchedulerTestSupport.assertRange;
import static com.matillion.scheduler.SchedulerTestSupport.settle;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Example 1 from the brief.
 *
 * <pre>
 *   config:  workers=4, tenants={A: 10/s}
 *   t=0      submit(A, job) x25            -> j1..j25
 * </pre>
 */
@DisplayName("Example 1: a tenant is held to its rate limit")
class Example1RateLimitTest {

    private static final TenantId A = TenantId.of("A");

    private FakeClock clock;
    private JobScheduler scheduler;

    @BeforeEach
    void setUp() {
        clock = new FakeClock();
        scheduler = new TenantJobScheduler(SchedulerConfig.builder()
                .workers(4)
                .tenant(A, RateLimit.perSecond(10))
                .clock(clock)
                // Large enough that this example exercises the rate limit, not the cap.
                .maxQueuedPerTenant(64)
                .build());
    }

    @AfterEach
    void tearDown() {
        scheduler.close();
    }

    @Test
    @DisplayName("25 jobs at 10/s drain over three seconds, ten at a time")
    void drainsTenPerSecond() {
        List<JobId> jobs = new ArrayList<>();
        for (int i = 0; i < 25; i++) {
            jobs.add(scheduler.submit(A, () -> { }));
        }

        // t=0: j1-j10 are SUCCEEDED; j11-j25 are QUEUED
        settle(scheduler);
        assertRange(scheduler, jobs, 1, 10, JobStatus.SUCCEEDED);
        assertRange(scheduler, jobs, 11, 25, JobStatus.QUEUED);

        // advance(1s) -> t=1s: j11-j20 are SUCCEEDED; j21-j25 are QUEUED
        clock.advanceSeconds(1);
        settle(scheduler);
        assertRange(scheduler, jobs, 1, 20, JobStatus.SUCCEEDED);
        assertRange(scheduler, jobs, 21, 25, JobStatus.QUEUED);

        // advance(1s) -> t=2s: all 25 are SUCCEEDED
        clock.advanceSeconds(1);
        settle(scheduler);
        assertRange(scheduler, jobs, 1, 25, JobStatus.SUCCEEDED);
    }

    @Test
    @DisplayName("the burst is spent exactly, not approximately")
    void burstIsExact() {
        List<JobId> jobs = new ArrayList<>();
        for (int i = 0; i < 11; i++) {
            jobs.add(scheduler.submit(A, () -> { }));
        }
        settle(scheduler);

        // The eleventh job is the whole point: an off-by-one or a floating-point refill
        // would let it through, or hold the tenth back.
        assertRange(scheduler, jobs, 1, 10, JobStatus.SUCCEEDED);
        assertRange(scheduler, jobs, 11, 11, JobStatus.QUEUED);
    }

    @Test
    @DisplayName("refill is continuous: one permit returns after a tenth of a second")
    void refillsWithinTheSecond() {
        List<JobId> jobs = new ArrayList<>();
        for (int i = 0; i < 12; i++) {
            jobs.add(scheduler.submit(A, () -> { }));
        }
        settle(scheduler);
        assertRange(scheduler, jobs, 11, 12, JobStatus.QUEUED);

        // 10/s means one permit every 100ms once the burst is gone, so a tenth of a second
        // buys exactly one job and not two.
        clock.advanceMillis(100);
        settle(scheduler);
        assertRange(scheduler, jobs, 11, 11, JobStatus.SUCCEEDED);
        assertRange(scheduler, jobs, 12, 12, JobStatus.QUEUED);
    }
}
