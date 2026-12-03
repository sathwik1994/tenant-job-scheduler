package com.matillion.scheduler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/** Shared helpers so the example tests read like the tables in the brief. */
final class SchedulerTestSupport {

    /**
     * Generous enough that a wedged scheduler fails the build instead of hanging it, and
     * never actually waited for: {@code awaitQuiescence} returns the moment the scheduler
     * settles, which on a fake clock is immediate.
     */
    static final Duration SETTLE = Duration.ofSeconds(10);

    private SchedulerTestSupport() {
    }

    /** Blocks until the scheduler can make no further progress without more time or work. */
    static void settle(JobScheduler scheduler) {
        try {
            assertTrue(
                    scheduler.awaitQuiescence(SETTLE),
                    "scheduler did not reach quiescence within " + SETTLE);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("interrupted while waiting for quiescence", e);
        }
    }

    /** Asserts the status of {@code ids[from-1] .. ids[to-1]}, i.e. 1-based and inclusive. */
    static void assertRange(JobScheduler scheduler, List<JobId> ids, int from, int to,
                            JobStatus expected) {
        for (int n = from; n <= to; n++) {
            assertEquals(expected, scheduler.status(ids.get(n - 1)),
                    "job #" + n + " (" + ids.get(n - 1) + ")");
        }
    }

    static long countWithStatus(JobScheduler scheduler, List<JobId> ids, JobStatus expected) {
        return ids.stream().filter(id -> scheduler.status(id) == expected).count();
    }

    /** A job that records how many times it was executed. */
    static final class CountingJob implements Job {

        private final AtomicInteger runs = new AtomicInteger();

        @Override
        public void run() {
            runs.incrementAndGet();
        }

        int runs() {
            return runs.get();
        }

        boolean ran() {
            return runs.get() > 0;
        }
    }
}
