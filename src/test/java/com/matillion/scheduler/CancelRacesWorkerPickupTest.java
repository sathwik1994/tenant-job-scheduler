package com.matillion.scheduler;

import static com.matillion.scheduler.SchedulerTestSupport.settle;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.matillion.scheduler.SchedulerTestSupport.CountingJob;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * C5: {@code cancel()} racing a worker pickup — exactly one wins.
 *
 * <h2>How the race is actually produced</h2>
 * A job can only be picked up once it is {@code QUEUED}, and a job is only {@code QUEUED} if
 * it could not run at submit time. So each trial parks the single worker on a job that
 * blocks on a latch, which forces the next submit onto the queue and leaves the dispatcher
 * waiting for a free worker. Opening the latch and calling {@code cancel} are then released
 * from the same {@link CyclicBarrier}, so the dispatcher's claim and the cancel reach the
 * job's status word at roughly the same instant.
 *
 * <p>The strict assertion is the invariant, which must hold on every interleaving:
 * {@code cancel} returning {@code true} and the job body executing are mutually exclusive,
 * and exactly one of them happens. A separate pair of tests pins each winner deterministically,
 * so neither side of the branch can rot untested if the race happens to land one way on a
 * given machine.
 */
@DisplayName("C5: cancel racing a worker pickup")
class CancelRacesWorkerPickupTest {

    private static final TenantId A = TenantId.of("A");
    private static final int TRIALS = 400;

    private FakeClock clock;
    private JobScheduler scheduler;
    private ExecutorService canceller;

    @BeforeEach
    void setUp() {
        clock = new FakeClock();
        scheduler = new TenantJobScheduler(SchedulerConfig.builder()
                // One worker, so a gate job reliably starves the queue behind it.
                .workers(1)
                // Effectively unlimited: this test is about the claim race, not throttling.
                .tenant(A, RateLimit.perSecond(10_000_000))
                .maxQueuedPerTenant(16)
                .clock(clock)
                .build());
        canceller = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "canceller");
            t.setDaemon(true);
            return t;
        });
    }

    @AfterEach
    void tearDown() {
        canceller.shutdownNow();
        scheduler.close();
    }

    @Test
    @DisplayName("over many interleavings, a cancelled job never runs and a run job is never cancelled")
    void exactlyOneWinner() throws Exception {
        int cancelWins = 0;
        int pickupWins = 0;

        for (int trial = 0; trial < TRIALS; trial++) {
            CountDownLatch gateOpen = new CountDownLatch(1);
            CountDownLatch gateEntered = new CountDownLatch(1);
            scheduler.submit(A, () -> {
                gateEntered.countDown();
                gateOpen.await();
            });
            // Make sure the worker is genuinely occupied before queueing the target,
            // otherwise the target could be dispatched at submit time and there would be
            // no race to observe.
            assertTrue(gateEntered.await(10, TimeUnit.SECONDS));

            CountingJob target = new CountingJob();
            JobId id = scheduler.submit(A, target);
            assertEquals(JobStatus.QUEUED, scheduler.status(id),
                    "the target must be queued for a pickup race to exist");

            CyclicBarrier start = new CyclicBarrier(2);
            // The dispatcher has to wake from a condition wait, take the lock and claim
            // the head before it can touch the status word, which is tens of microseconds.
            // The sweep has to be that wide to land on both sides of that window - a
            // handful of spins always lets the already-running canceller win.
            int jitter = (trial % 40) * 400;
            Future<Boolean> cancelled = canceller.submit(() -> {
                await(start);
                // Varying the delay walks the cancel across the dispatcher's claim window,
                // so successive trials land on both sides of it.
                for (int i = 0; i < jitter; i++) {
                    Thread.onSpinWait();
                }
                return scheduler.cancel(id);
            });

            await(start);
            gateOpen.countDown();

            boolean cancelWon = cancelled.get();
            settle(scheduler);

            if (cancelWon) {
                cancelWins++;
                assertEquals(JobStatus.CANCELLED, scheduler.status(id),
                        "cancel claimed the job, so it must be CANCELLED");
                assertEquals(0, target.runs(),
                        "cancel won the race, so the body must never have run");
            } else {
                pickupWins++;
                assertEquals(JobStatus.SUCCEEDED, scheduler.status(id),
                        "cancel lost the race, so the worker must have run the job");
                assertEquals(1, target.runs(),
                        "the worker won the race, so the body ran exactly once");
            }
            assertTrue(target.runs() <= 1, "a job must never run twice");
        }

        // Not an assertion about which side wins - only that the loop did what it claimed.
        assertEquals(TRIALS, cancelWins + pickupWins);
        System.out.println("C5 race outcomes over " + TRIALS + " trials: "
                + cancelWins + " cancelled before pickup, "
                + pickupWins + " picked up before cancel");
    }

    @Test
    @DisplayName("when cancel gets there first, the worker finds nothing to run")
    void cancelWinsDeterministically() throws Exception {
        CountDownLatch gateOpen = new CountDownLatch(1);
        CountDownLatch gateEntered = new CountDownLatch(1);
        scheduler.submit(A, () -> {
            gateEntered.countDown();
            gateOpen.await();
        });
        assertTrue(gateEntered.await(10, TimeUnit.SECONDS));

        CountingJob target = new CountingJob();
        JobId id = scheduler.submit(A, target);
        assertEquals(JobStatus.QUEUED, scheduler.status(id));

        // The worker cannot possibly have claimed it: it is still blocked on the gate.
        assertTrue(scheduler.cancel(id));

        gateOpen.countDown();
        settle(scheduler);

        assertEquals(JobStatus.CANCELLED, scheduler.status(id));
        assertEquals(0, target.runs());
        assertFalse(scheduler.cancel(id), "the losing cancel is told it lost");
    }

    @Test
    @DisplayName("when the worker gets there first, cancel is refused")
    void pickupWinsDeterministically() throws Exception {
        CountingJob target = new CountingJob();
        JobId id = scheduler.submit(A, target);
        settle(scheduler);

        assertEquals(JobStatus.SUCCEEDED, scheduler.status(id));
        assertEquals(1, target.runs());
        assertFalse(scheduler.cancel(id), "a job that has already run cannot be cancelled");
        assertEquals(JobStatus.SUCCEEDED, scheduler.status(id));
    }

    @Test
    @DisplayName("concurrent cancels of the same job produce exactly one winner")
    void onlyOneConcurrentCancelWins() throws Exception {
        int contenders = 8;
        for (int trial = 0; trial < 200; trial++) {
            CountDownLatch gateOpen = new CountDownLatch(1);
            CountDownLatch gateEntered = new CountDownLatch(1);
            scheduler.submit(A, () -> {
                gateEntered.countDown();
                gateOpen.await();
            });
            assertTrue(gateEntered.await(10, TimeUnit.SECONDS));

            JobId id = scheduler.submit(A, () -> { });
            CyclicBarrier start = new CyclicBarrier(contenders);
            ExecutorService pool = Executors.newFixedThreadPool(contenders);
            try {
                List<Future<Boolean>> results = new ArrayList<>();
                for (int i = 0; i < contenders; i++) {
                    results.add(pool.submit(() -> {
                        await(start);
                        return scheduler.cancel(id);
                    }));
                }
                int winners = 0;
                for (Future<Boolean> result : results) {
                    if (result.get()) {
                        winners++;
                    }
                }
                assertEquals(1, winners,
                        "cancel is a compare-and-set, so exactly one caller can succeed");
            } finally {
                pool.shutdownNow();
                gateOpen.countDown();
                settle(scheduler);
            }
        }
    }

    private static void await(CyclicBarrier barrier) {
        try {
            barrier.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("interrupted at the barrier", e);
        } catch (BrokenBarrierException e) {
            throw new AssertionError("barrier broken", e);
        }
    }
}
