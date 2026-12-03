package com.matillion.scheduler;

import static com.matillion.scheduler.SchedulerTestSupport.settle;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.matillion.scheduler.SchedulerTestSupport.CountingJob;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Example 3 from the brief.
 *
 * <pre>
 *   config:  workers=4, tenants={A: 1/s}
 *   t=0      submit(A, job) -> j1
 *   t=0      submit(A, job) -> j2
 *   t=0      cancel(j2)
 *   advance(1s)
 *   t=1s     cancel(j2)
 * </pre>
 */
@DisplayName("Example 3: cancelling a queued job")
class Example3CancelQueuedJobTest {

    private static final TenantId A = TenantId.of("A");

    private FakeClock clock;
    private JobScheduler scheduler;

    @BeforeEach
    void setUp() {
        clock = new FakeClock();
        scheduler = new TenantJobScheduler(SchedulerConfig.builder()
                .workers(4)
                .tenant(A, RateLimit.perSecond(1))
                .clock(clock)
                .build());
    }

    @AfterEach
    void tearDown() {
        scheduler.close();
    }

    @Test
    @DisplayName("a cancelled job never runs, and only the first cancel wins")
    void cancelledJobNeverRuns() {
        CountingJob first = new CountingJob();
        CountingJob second = new CountingJob();

        JobId j1 = scheduler.submit(A, first);
        JobId j2 = scheduler.submit(A, second);
        settle(scheduler);

        // t=0, after submits: j1 SUCCEEDED; j2 QUEUED
        assertEquals(JobStatus.SUCCEEDED, scheduler.status(j1));
        assertEquals(JobStatus.QUEUED, scheduler.status(j2));

        // first cancel(j2): returns true; j2 CANCELLED
        assertTrue(scheduler.cancel(j2), "first cancel should win");
        assertEquals(JobStatus.CANCELLED, scheduler.status(j2));

        // t=1s: j2 is still CANCELLED and never ran
        clock.advanceSeconds(1);
        settle(scheduler);
        assertEquals(JobStatus.CANCELLED, scheduler.status(j2));
        assertEquals(0, second.runs(), "a cancelled job must never execute");

        // second cancel(j2): returns false
        assertFalse(scheduler.cancel(j2), "a job can only be cancelled once");
        assertEquals(JobStatus.CANCELLED, scheduler.status(j2));
        assertEquals(1, first.runs());
    }

    @Test
    @DisplayName("cancelling the head of the queue does not hold up the jobs behind it")
    void cancellingTheHeadDoesNotBlockTheQueue() {
        scheduler.submit(A, () -> { });          // spends the only permit
        JobId head = scheduler.submit(A, () -> { });
        CountingJob behind = new CountingJob();
        JobId next = scheduler.submit(A, behind);
        settle(scheduler);

        assertTrue(scheduler.cancel(head));

        // The permit that the cancelled job would have consumed must still be there for the
        // job behind it: cancelling is not the same as running.
        clock.advanceSeconds(1);
        settle(scheduler);

        assertEquals(JobStatus.CANCELLED, scheduler.status(head));
        assertEquals(JobStatus.SUCCEEDED, scheduler.status(next));
        assertEquals(1, behind.runs());
    }

    @Test
    @DisplayName("cancelling a finished job, or an id we never issued, returns false")
    void cancelIsFalseForAnythingNotQueued() {
        JobId done = scheduler.submit(A, () -> { });
        settle(scheduler);

        assertEquals(JobStatus.SUCCEEDED, scheduler.status(done));
        assertFalse(scheduler.cancel(done), "a completed job cannot be cancelled");
        assertFalse(scheduler.cancel(new JobId(999_999)), "an unknown id cannot be cancelled");
    }
}
