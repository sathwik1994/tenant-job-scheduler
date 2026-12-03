package com.matillion.scheduler;

import static com.matillion.scheduler.SchedulerTestSupport.settle;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.matillion.scheduler.SchedulerTestSupport.CountingJob;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.random.RandomGenerator;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Properties that must hold for any interleaving, checked under concurrent submit/cancel
 * churn rather than against a scripted sequence.
 */
@DisplayName("Scheduler invariants")
class SchedulerInvariantsTest {

    private static final List<TenantId> TENANTS =
            List.of(TenantId.of("A"), TenantId.of("B"), TenantId.of("C"), TenantId.of("D"));

    @Test
    @DisplayName("under concurrent submit and cancel churn, no job runs twice and status always agrees with reality")
    void noJobRunsTwiceUnderChurn() throws Exception {
        int submitters = 6;
        int perSubmitter = 400;
        FakeClock clock = new FakeClock();

        SchedulerConfig.Builder builder = SchedulerConfig.builder()
                .workers(4)
                .maxQueuedPerTenant(512)
                .maxRetainedTerminalJobs(100_000)
                .clock(clock);
        for (TenantId tenant : TENANTS) {
            builder.tenant(tenant, RateLimit.perSecond(1_000_000));
        }

        Map<JobId, CountingJob> bodies = new ConcurrentHashMap<>();
        AtomicInteger rejected = new AtomicInteger();
        AtomicInteger cancelsAccepted = new AtomicInteger();

        try (JobScheduler scheduler = new TenantJobScheduler(builder.build())) {
            CountDownLatch start = new CountDownLatch(1);
            CountDownLatch done = new CountDownLatch(submitters);
            List<Thread> threads = new ArrayList<>();

            for (int s = 0; s < submitters; s++) {
                int seed = s;
                Thread thread = new Thread(() -> {
                    RandomGenerator random = RandomGenerator.of("L64X128MixRandom");
                    List<JobId> mine = new ArrayList<>();
                    try {
                        start.await();
                        for (int i = 0; i < perSubmitter; i++) {
                            TenantId tenant = TENANTS.get((seed + i) % TENANTS.size());
                            CountingJob body = new CountingJob();
                            try {
                                JobId id = scheduler.submit(tenant, body);
                                bodies.put(id, body);
                                mine.add(id);
                            } catch (QueueFullException e) {
                                rejected.incrementAndGet();
                            }
                            // Cancel something submitted a little earlier, so cancels land
                            // on jobs in every lifecycle state.
                            if (!mine.isEmpty() && random.nextInt(3) == 0) {
                                JobId victim = mine.get(random.nextInt(mine.size()));
                                if (scheduler.cancel(victim)) {
                                    cancelsAccepted.incrementAndGet();
                                }
                            }
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        done.countDown();
                    }
                }, "submitter-" + s);
                thread.setDaemon(true);
                threads.add(thread);
                thread.start();
            }

            start.countDown();
            assertTrue(done.await(30, TimeUnit.SECONDS), "submitters did not finish");
            for (Thread thread : threads) {
                thread.join(TimeUnit.SECONDS.toMillis(5));
            }
            settle(scheduler);

            int succeeded = 0;
            int cancelled = 0;
            for (Map.Entry<JobId, CountingJob> entry : bodies.entrySet()) {
                JobStatus status = scheduler.status(entry.getKey());
                int runs = entry.getValue().runs();

                assertTrue(runs <= 1, entry.getKey() + " ran " + runs + " times");
                switch (status) {
                    case SUCCEEDED -> {
                        succeeded++;
                        assertEquals(1, runs, entry.getKey() + " is SUCCEEDED but did not run");
                    }
                    case CANCELLED -> {
                        cancelled++;
                        assertEquals(0, runs, entry.getKey() + " is CANCELLED but ran anyway");
                    }
                    // Nothing may still be queued or running once the scheduler is quiescent
                    // and the limiter has permits to spare.
                    default -> throw new AssertionError(
                            entry.getKey() + " settled in unexpected state " + status);
                }
            }

            assertEquals(bodies.size(), succeeded + cancelled);
            assertEquals(cancelled, cancelsAccepted.get(),
                    "every accepted cancel must correspond to exactly one CANCELLED job");
            assertTrue(succeeded > 0, "the run expects some jobs to have actually run");
            assertTrue(cancelled > 0, "the run expects some cancels to have won");
            System.out.println("Churn: " + succeeded + " succeeded, " + cancelled
                    + " cancelled, " + rejected.get() + " rejected at the queue cap");
        }
    }

    @Test
    @DisplayName("a throwing job is reported as FAILED and does not take the worker down with it")
    void failingJobIsIsolated() {
        FakeClock clock = new FakeClock();
        TenantId a = TenantId.of("A");
        RuntimeException boom = new RuntimeException("boom");

        try (TenantJobScheduler scheduler = new TenantJobScheduler(SchedulerConfig.builder()
                .workers(1)
                .tenant(a, RateLimit.perSecond(100))
                .clock(clock)
                .build())) {

            JobId failing = scheduler.submit(a, () -> {
                throw boom;
            });
            CountingJob after = new CountingJob();
            JobId following = scheduler.submit(a, after);
            settle(scheduler);

            assertEquals(JobStatus.FAILED, scheduler.status(failing));
            assertSame(boom, scheduler.failureOf(failing), "the cause is preserved, not swallowed");
            // The pool has exactly one worker, so this only passes if that worker survived.
            assertEquals(JobStatus.SUCCEEDED, scheduler.status(following));
            assertEquals(1, after.runs());
        }
    }

    @Test
    @DisplayName("a failed job still costs its tenant a permit")
    void failureConsumesAPermit() {
        FakeClock clock = new FakeClock();
        TenantId a = TenantId.of("A");

        try (JobScheduler scheduler = new TenantJobScheduler(SchedulerConfig.builder()
                .workers(4)
                .tenant(a, RateLimit.perSecond(1))
                .clock(clock)
                .build())) {

            JobId failing = scheduler.submit(a, () -> {
                throw new IllegalStateException("boom");
            });
            JobId next = scheduler.submit(a, () -> { });
            settle(scheduler);

            // The job occupied a worker and did work, successfully or not; pretending
            // otherwise would let a tenant whose jobs always fail run without limit.
            assertEquals(JobStatus.FAILED, scheduler.status(failing));
            assertEquals(JobStatus.QUEUED, scheduler.status(next));
        }
    }

    @Test
    @DisplayName("status rejects ids this scheduler never issued")
    void unknownIdIsRejected() {
        FakeClock clock = new FakeClock();
        TenantId a = TenantId.of("A");

        try (JobScheduler scheduler = new TenantJobScheduler(SchedulerConfig.builder()
                .workers(1)
                .tenant(a, RateLimit.perSecond(10))
                .clock(clock)
                .build())) {

            assertThrows(UnknownJobException.class, () -> scheduler.status(new JobId(42)));
            assertThrows(IllegalArgumentException.class,
                    () -> scheduler.submit(TenantId.of("nope"), () -> { }));
        }
    }

    @Test
    @DisplayName("terminal records are evicted oldest-first so a long-lived scheduler stays bounded")
    void terminalRecordsAreBounded() {
        FakeClock clock = new FakeClock();
        TenantId a = TenantId.of("A");

        try (JobScheduler scheduler = new TenantJobScheduler(SchedulerConfig.builder()
                .workers(2)
                .tenant(a, RateLimit.perSecond(100_000))
                .maxRetainedTerminalJobs(10)
                .clock(clock)
                .build())) {

            List<JobId> ids = new ArrayList<>();
            for (int i = 0; i < 50; i++) {
                ids.add(scheduler.submit(a, () -> { }));
                settle(scheduler);
            }

            assertThrows(UnknownJobException.class, () -> scheduler.status(ids.get(0)),
                    "the oldest terminal record should have been evicted");
            assertEquals(JobStatus.SUCCEEDED, scheduler.status(ids.get(49)),
                    "the most recent record is always retained");
        }
    }

    @Test
    @DisplayName("a closed scheduler refuses new work")
    void closedSchedulerRefusesWork() {
        FakeClock clock = new FakeClock();
        TenantId a = TenantId.of("A");

        JobScheduler scheduler = new TenantJobScheduler(SchedulerConfig.builder()
                .workers(1)
                .tenant(a, RateLimit.perSecond(10))
                .clock(clock)
                .build());
        JobId done = scheduler.submit(a, () -> { });
        settle(scheduler);

        scheduler.close();
        scheduler.close(); // idempotent

        assertThrows(IllegalStateException.class, () -> scheduler.submit(a, () -> { }));
        // Already-known statuses remain readable after shutdown.
        assertEquals(JobStatus.SUCCEEDED, scheduler.status(done));
        assertFalse(scheduler.cancel(done));
    }

    @Test
    @DisplayName("the configured memory ceiling is a number you can read off the config")
    void memoryCeilingIsComputable() {
        SchedulerConfig config = SchedulerConfig.builder()
                .workers(4)
                .tenant("A", RateLimit.perSecond(10))
                .tenant("B", RateLimit.perSecond(10))
                .maxQueuedPerTenant(100)
                .maxRetainedTerminalJobs(1_000)
                .build();

        assertEquals(2L * 100 + 4 + 1_000, config.memoryCeilingInJobRecords());
    }
}
