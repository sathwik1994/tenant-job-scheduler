package com.matillion.scheduler;

import static com.matillion.scheduler.SchedulerTestSupport.assertRange;
import static com.matillion.scheduler.SchedulerTestSupport.settle;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Example 2 from the brief.
 *
 * <pre>
 *   config:  workers=4, tenants={A: 10/s, B: 10/s}
 *   t=0      submit(A, job) x25            -> a1..a25
 *   t=0      submit(B, job) x5             -> b1..b5
 * </pre>
 */
@DisplayName("Example 2: tenants are isolated")
class Example2TenantIsolationTest {

    private static final TenantId A = TenantId.of("A");
    private static final TenantId B = TenantId.of("B");

    private FakeClock clock;
    private JobScheduler scheduler;

    @BeforeEach
    void setUp() {
        clock = new FakeClock();
        scheduler = new TenantJobScheduler(SchedulerConfig.builder()
                .workers(4)
                .tenant(A, RateLimit.perSecond(10))
                .tenant(B, RateLimit.perSecond(10))
                .clock(clock)
                .maxQueuedPerTenant(64)
                .build());
    }

    @AfterEach
    void tearDown() {
        scheduler.close();
    }

    @Test
    @DisplayName("a throttled tenant does not delay a quiet one")
    void throttledTenantDoesNotDelayAnother() {
        List<JobId> a = new ArrayList<>();
        for (int i = 0; i < 25; i++) {
            a.add(scheduler.submit(A, () -> { }));
        }
        List<JobId> b = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            b.add(scheduler.submit(B, () -> { }));
        }

        settle(scheduler);

        // a1-a10 and b1-b5 are SUCCEEDED; a11-a25 are QUEUED.
        assertRange(scheduler, a, 1, 10, JobStatus.SUCCEEDED);
        assertRange(scheduler, a, 11, 25, JobStatus.QUEUED);
        assertRange(scheduler, b, 1, 5, JobStatus.SUCCEEDED);
    }

    @Test
    @DisplayName("B is served in the same settling pass even though A is submitted first and saturated")
    void quietTenantIsNotStarvedBehindADeepQueue() {
        // A is given far more work than it has permits for, and gets it in first, so a
        // first-come-first-served dispatcher would hand every one of its permits to A and
        // only then look at B. B must still get through on the same pass.
        for (int i = 0; i < 60; i++) {   // 10 run at once, 50 queue; cap is 64
            scheduler.submit(A, () -> { });
        }
        JobId b1 = scheduler.submit(B, () -> { });

        settle(scheduler);

        assertEquals(JobStatus.SUCCEEDED, scheduler.status(b1),
                "B's only job should have run: its own limiter has permits to spare");
    }

    @Test
    @DisplayName("each tenant's limiter refills independently")
    void limitersRefillIndependently() {
        List<JobId> a = new ArrayList<>();
        for (int i = 0; i < 15; i++) {
            a.add(scheduler.submit(A, () -> { }));
        }
        settle(scheduler);
        assertRange(scheduler, a, 11, 15, JobStatus.QUEUED);

        // B has not spent anything, so its full burst is available immediately even though
        // A is mid-throttle.
        List<JobId> b = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            b.add(scheduler.submit(B, () -> { }));
        }
        settle(scheduler);

        assertRange(scheduler, b, 1, 10, JobStatus.SUCCEEDED);
        assertRange(scheduler, a, 11, 15, JobStatus.QUEUED);
    }
}
