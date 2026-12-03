package com.matillion.scheduler;

import static com.matillion.scheduler.SchedulerTestSupport.assertRange;
import static com.matillion.scheduler.SchedulerTestSupport.settle;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Example 4 from the brief.
 *
 * <pre>
 *   config:  workers=4, tenants={A: 1/s}, maxQueued=3
 *   t=0      submit(A, job) x5
 * </pre>
 */
@DisplayName("Example 4: the queue is full")
class Example4QueueFullTest {

    private static final TenantId A = TenantId.of("A");

    private FakeClock clock;
    private JobScheduler scheduler;

    @BeforeEach
    void setUp() {
        clock = new FakeClock();
        scheduler = new TenantJobScheduler(SchedulerConfig.builder()
                .workers(4)
                .tenant(A, RateLimit.perSecond(1))
                .maxQueuedPerTenant(3)
                .clock(clock)
                .build());
    }

    @AfterEach
    void tearDown() {
        scheduler.close();
    }

    @Test
    @DisplayName("the fifth submit fails immediately and does not block")
    void overCapacitySubmitFailsFast() {
        List<JobId> accepted = new ArrayList<>();

        // submit 1: accepted and runs immediately. It takes the tenant's only permit, so it
        // is dispatched straight to a worker and never occupies a queue slot.
        accepted.add(scheduler.submit(A, () -> { }));
        // submits 2-4: accepted and QUEUED (queue holds 3).
        accepted.add(scheduler.submit(A, () -> { }));
        accepted.add(scheduler.submit(A, () -> { }));
        accepted.add(scheduler.submit(A, () -> { }));

        // submit 5: fails immediately with a queue-full error and does not block.
        // assertTimeoutPreemptively is the assertion that it did not block: the call is
        // made on a separate thread that is killed if it has not returned in a second.
        QueueFullException rejected = assertTimeoutPreemptively(
                Duration.ofSeconds(1),
                () -> assertThrows(QueueFullException.class,
                        () -> scheduler.submit(A, () -> { })),
                "submit must fail fast rather than apply back-pressure to the caller");

        assertEquals(A, rejected.tenant());
        assertEquals(3, rejected.capacity());

        settle(scheduler);
        assertRange(scheduler, accepted, 1, 1, JobStatus.SUCCEEDED);
        assertRange(scheduler, accepted, 2, 4, JobStatus.QUEUED);
    }

    @Test
    @DisplayName("capacity is returned as the queue drains, so the cap is a depth and not a quota")
    void capacityIsReusable() {
        scheduler.submit(A, () -> { });                      // spends the permit, not a slot
        for (int i = 0; i < 3; i++) {
            scheduler.submit(A, () -> { });                  // fills the queue
        }
        assertThrows(QueueFullException.class, () -> scheduler.submit(A, () -> { }));

        // One second buys one permit, so one queued job leaves and one slot frees up.
        clock.advanceSeconds(1);
        settle(scheduler);

        JobId admitted = scheduler.submit(A, () -> { });
        assertEquals(JobStatus.QUEUED, scheduler.status(admitted));
        assertThrows(QueueFullException.class, () -> scheduler.submit(A, () -> { }),
                "the queue should be back at capacity after re-filling the freed slot");
    }

    @Test
    @DisplayName("a cancelled job gives its queue slot back")
    void cancellingFreesCapacity() {
        scheduler.submit(A, () -> { });
        JobId first = scheduler.submit(A, () -> { });
        scheduler.submit(A, () -> { });
        scheduler.submit(A, () -> { });
        assertThrows(QueueFullException.class, () -> scheduler.submit(A, () -> { }));

        scheduler.cancel(first);
        settle(scheduler);

        // The tombstone is swept from the head of the queue, so the slot is usable again
        // without waiting for a permit.
        assertEquals(JobStatus.QUEUED, scheduler.status(scheduler.submit(A, () -> { })));
    }

    @Test
    @DisplayName("one tenant filling its queue does not consume another tenant's capacity")
    void capacityIsPerTenant() {
        TenantId b = TenantId.of("B");
        try (JobScheduler shared = new TenantJobScheduler(SchedulerConfig.builder()
                .workers(4)
                .tenant(A, RateLimit.perSecond(1))
                .tenant(b, RateLimit.perSecond(1))
                .maxQueuedPerTenant(3)
                .clock(clock)
                .build())) {

            for (int i = 0; i < 4; i++) {
                shared.submit(A, () -> { });
            }
            assertThrows(QueueFullException.class, () -> shared.submit(A, () -> { }));

            // B's queue is its own and still empty.
            for (int i = 0; i < 4; i++) {
                shared.submit(b, () -> { });
            }
            assertThrows(QueueFullException.class, () -> shared.submit(b, () -> { }));
        }
    }
}
