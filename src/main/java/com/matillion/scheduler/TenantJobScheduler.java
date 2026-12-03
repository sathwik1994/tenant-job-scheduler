package com.matillion.scheduler;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Default {@link JobScheduler}: one dispatcher thread deciding <em>what</em> runs, a fixed
 * pool of workers doing the running.
 *
 * <h2>Shape</h2>
 * <pre>
 *   submit(tenant, job)
 *        |  fast path: tenant's queue empty, a worker free, a permit available
 *        |      -> claim + dispatch on the calling thread, never touching the queue
 *        '- otherwise -> tenant's bounded FIFO queue, then wake the dispatcher
 *
 *   dispatcher (1 thread)            workers (N threads)
 *     round-robin over tenants         ready.take()
 *     skip those with no permit        run the job body
 *     claim head job (CAS)             record SUCCEEDED / FAILED
 *     consume permit                   release worker slot, wake dispatcher
 *     hand to ready queue
 *     else block until the next
 *       permit time or a signal
 * </pre>
 *
 * <h2>Why a single dispatcher</h2>
 * The rate-limit decision and the fairness decision are the same decision: "of all the jobs
 * I could start right now, which one should I?". Answering it needs a coherent view of every
 * tenant's queue and every tenant's permit state at one instant. Concentrating that in one
 * thread makes the central invariant — a permit is consumed if and only if a job starts —
 * a property of straight-line code rather than of an interleaving. The workers then need to
 * know nothing about tenants, limits or fairness; they take work and run it.
 *
 * <p>The alternative, workers that each pull from the queues and consult the limiter
 * themselves, removes the dispatcher as a throughput ceiling but spreads the invariant
 * across N threads and makes round-robin fairness genuinely hard. At the scale this is
 * built for — a dispatcher decision is a handful of array reads and one CAS, so hundreds of
 * thousands per second — the ceiling is far above what N real workers running real jobs can
 * consume. See NOTES.md.
 *
 * <h2>Why the fast path exists</h2>
 * It is not an optimisation. Without it, whether an immediately-runnable job occupies a
 * queue slot depends on whether the dispatcher happened to drain it yet, which would make
 * the queue-full boundary (Example 4) a race. With it, a job that can run now never enters
 * the queue, so queue depth is a function of the calls made rather than of thread timing.
 *
 * <h2>Locking</h2>
 * One {@link ReentrantLock} guards the queues, the round-robin cursor and the in-flight
 * count. No job body ever runs under it. {@code cancel} deliberately does <em>not</em> take
 * it for the state transition itself (see {@link JobRecord}); it takes it only to wake the
 * dispatcher afterwards.
 */
public final class TenantJobScheduler implements JobScheduler {

    private static final long SHUTDOWN_JOIN_MILLIS = 2_000L;

    private final SchedulerConfig config;
    private final Clock clock;
    private final RateLimiter rateLimiter;

    /** Tenants in declaration order; the round-robin cursor indexes into this. */
    private final List<TenantId> tenants;

    // ---- guarded by lock ------------------------------------------------------------
    private final ReentrantLock lock = new ReentrantLock();
    /** Woken when the dispatcher may have new work to do. */
    private final Condition dispatcherWakeup = lock.newCondition();
    /** Woken when the scheduler may have become quiescent. */
    private final Condition quiescenceReached = lock.newCondition();
    private final Map<TenantId, ArrayDeque<JobId>> queues;
    private int roundRobinCursor;
    /** Jobs claimed but not yet terminal: handed to a worker, or running on one. */
    private int inFlight;
    private boolean closed;
    // ---------------------------------------------------------------------------------

    /**
     * One permit per idle worker. Acquired before a job is claimed and released once it is
     * terminal, so it bounds {@code ready.size() + running} at {@code workers} and keeps the
     * handoff queue from growing without limit when jobs are slower than the permit rate.
     */
    private final Semaphore workerSlots;
    /** Handoff from dispatcher to workers. Capacity equals the slot count, so never full. */
    private final BlockingQueue<JobRecord> ready;

    private final Map<JobId, JobRecord> records = new ConcurrentHashMap<>();
    private final ConcurrentLinkedQueue<JobId> terminalOrder = new ConcurrentLinkedQueue<>();
    private final AtomicInteger retainedTerminal = new AtomicInteger();
    private final AtomicLong nextJobId = new AtomicLong();

    private final Thread dispatcher;
    private final List<Thread> workers;

    public TenantJobScheduler(SchedulerConfig config) {
        this(config, new TokenBucketRateLimiter(config.clock(), config.rateLimits()));
    }

    /** Injection point for an alternative {@link RateLimiter} strategy (C4). */
    public TenantJobScheduler(SchedulerConfig config, RateLimiter rateLimiter) {
        this.config = Objects.requireNonNull(config, "config");
        this.clock = config.clock();
        this.rateLimiter = Objects.requireNonNull(rateLimiter, "rateLimiter");
        this.tenants = config.tenants();

        Map<TenantId, ArrayDeque<JobId>> initial = new HashMap<>();
        for (TenantId tenant : tenants) {
            initial.put(tenant, new ArrayDeque<>());
        }
        this.queues = Map.copyOf(initial);

        this.workerSlots = new Semaphore(config.workers());
        this.ready = new ArrayBlockingQueue<>(config.workers());

        // Started last, after every field above is assigned, so no thread can observe a
        // half-built scheduler.
        this.workers = new ArrayList<>(config.workers());
        for (int i = 0; i < config.workers(); i++) {
            Thread worker = new Thread(this::workerLoop, "job-worker-" + i);
            worker.setDaemon(true);
            this.workers.add(worker);
            worker.start();
        }
        this.dispatcher = new Thread(this::dispatchLoop, "job-dispatcher");
        this.dispatcher.setDaemon(true);
        this.dispatcher.start();

        // A test clock jumping forward is the only thing that can make a throttled job
        // eligible without any call into the scheduler, so it has to be able to say so.
        clock.addTimeListener(this::onClockAdvanced);
    }

    // =====================================================================================
    // Public API
    // =====================================================================================

    @Override
    public JobId submit(TenantId tenant, Job job) {
        Objects.requireNonNull(tenant, "tenant");
        Objects.requireNonNull(job, "job");

        JobId id = new JobId(nextJobId.incrementAndGet());
        JobRecord record = new JobRecord(id, tenant, job);

        lock.lock();
        try {
            if (closed) {
                throw new IllegalStateException("scheduler is closed");
            }
            ArrayDeque<JobId> queue = queues.get(tenant);
            if (queue == null) {
                throw new IllegalArgumentException("unknown tenant " + tenant);
            }
            dropCancelledHead(queue);

            if (queue.isEmpty() && workerSlots.tryAcquire()) {
                if (rateLimiter.tryAcquire(tenant)) {
                    // The id has not been returned to the caller yet, so nothing can hold it
                    // and nothing can be racing cancel(id): this claim cannot lose.
                    boolean claimed = record.tryStart();
                    assert claimed : "a job nobody can reference yet was already claimed";
                    register(record);
                    inFlight++;
                    dispatch(record);
                    return id;
                }
                workerSlots.release();
            }

            if (queue.size() >= config.maxQueuedPerTenant()) {
                // Thrown before anything is mutated, so a rejected submit leaves no trace
                // beyond a skipped id.
                throw new QueueFullException(tenant, config.maxQueuedPerTenant());
            }
            register(record);
            queue.addLast(id);
            signalStateChanged();
            return id;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public boolean cancel(JobId id) {
        JobRecord record = records.get(Objects.requireNonNull(id, "id"));
        if (record == null) {
            return false;
        }
        if (!record.tryCancel()) {
            // Already RUNNING, already terminal, or a worker's claim won the race.
            return false;
        }
        retainTerminal(id);

        // The job is already CANCELLED; this only tells the dispatcher that the world
        // changed, so that it can drop the tombstone and re-evaluate quiescence.
        lock.lock();
        try {
            signalStateChanged();
        } finally {
            lock.unlock();
        }
        return true;
    }

    @Override
    public JobStatus status(JobId id) {
        JobRecord record = records.get(Objects.requireNonNull(id, "id"));
        if (record == null) {
            throw new UnknownJobException(id);
        }
        return record.status();
    }

    @Override
    public boolean awaitQuiescence(Duration timeout) throws InterruptedException {
        Objects.requireNonNull(timeout, "timeout");
        // Deliberately real time, not the injected clock: this is a watchdog against a
        // wedged scheduler, and a test clock that never advances would make it infinite.
        long deadline = System.nanoTime() + timeout.toNanos();
        lock.lock();
        try {
            while (!isQuiescent()) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    return false;
                }
                quiescenceReached.awaitNanos(remaining);
            }
            return true;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void close() {
        lock.lock();
        try {
            if (closed) {
                return;
            }
            closed = true;
            signalStateChanged();
        } finally {
            lock.unlock();
        }

        dispatcher.interrupt();
        workers.forEach(Thread::interrupt);
        try {
            dispatcher.join(SHUTDOWN_JOIN_MILLIS);
            for (Thread worker : workers) {
                worker.join(SHUTDOWN_JOIN_MILLIS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** @return the failure that moved {@code id} to {@code FAILED}, or {@code null}. */
    public Throwable failureOf(JobId id) {
        JobRecord record = records.get(Objects.requireNonNull(id, "id"));
        if (record == null) {
            throw new UnknownJobException(id);
        }
        return record.failure();
    }

    // =====================================================================================
    // Dispatcher
    // =====================================================================================

    private void dispatchLoop() {
        lock.lock();
        try {
            while (!closed) {
                long now = clock.nanoTime();
                TenantId tenant = claimNextEligibleTenant(now);

                if (tenant == null) {
                    quiescenceReached.signalAll();
                    long waitNanos = nanosUntilSomethingBecomesEligible(now);
                    if (waitNanos == Long.MAX_VALUE) {
                        // Nothing queued anywhere: only a submit, a cancel, a clock
                        // advance or close() can change that, and all of them signal.
                        dispatcherWakeup.await();
                    } else {
                        // Throttled. Under a real clock the timeout is the wakeup; under a
                        // test clock the clock listener gets there first.
                        dispatcherWakeup.awaitNanos(waitNanos);
                    }
                    continue;
                }

                if (!workerSlots.tryAcquire()) {
                    // Every worker is busy, so inFlight == workers > 0 and a completion is
                    // guaranteed to signal us. No timeout needed.
                    dispatcherWakeup.await();
                    continue;
                }

                JobRecord record = records.get(queues.get(tenant).pollFirst());
                if (record == null || !record.tryStart()) {
                    // Cancelled after the head was last inspected, or its record was
                    // evicted. It never ran, so it must not cost the tenant a permit.
                    workerSlots.release();
                    continue;
                }

                boolean permitted = rateLimiter.tryAcquire(tenant);
                assert permitted : "tenant " + tenant + " was eligible under this very lock";
                inFlight++;
                dispatch(record);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Picks the next tenant to serve and advances the round-robin cursor past it.
     *
     * <p>The rotation is what keeps tenants isolated on the <em>dispatch</em> side: without
     * it, a tenant with ten thousand queued jobs and permits to spare would be served until
     * its burst ran dry before the scan ever reached anyone else.
     *
     * @return an eligible tenant, or {@code null} if none can be served at {@code now}
     */
    private TenantId claimNextEligibleTenant(long now) {
        int count = tenants.size();
        for (int offset = 0; offset < count; offset++) {
            int index = (roundRobinCursor + offset) % count;
            TenantId tenant = tenants.get(index);
            if (!isEligible(tenant, now)) {
                continue;
            }
            roundRobinCursor = (index + 1) % count;
            return tenant;
        }
        return null;
    }

    private boolean isEligible(TenantId tenant, long now) {
        ArrayDeque<JobId> queue = queues.get(tenant);
        dropCancelledHead(queue);
        return !queue.isEmpty() && rateLimiter.nextPermitAtNanos(tenant) <= now;
    }

    /**
     * @return nanoseconds until the earliest moment any queued job could start, or
     *         {@link Long#MAX_VALUE} if nothing is queued anywhere
     */
    private long nanosUntilSomethingBecomesEligible(long now) {
        long earliest = Long.MAX_VALUE;
        for (TenantId tenant : tenants) {
            ArrayDeque<JobId> queue = queues.get(tenant);
            dropCancelledHead(queue);
            if (queue.isEmpty()) {
                continue;
            }
            long availableAt = rateLimiter.nextPermitAtNanos(tenant);
            earliest = Math.min(earliest, Math.max(0L, availableAt - now));
        }
        return earliest;
    }

    /**
     * Discards cancelled jobs sitting at the head of {@code queue}.
     *
     * <p>{@code cancel} only flips a status; it does not remove the id from the queue, which
     * keeps cancellation O(1) and off the dispatcher's lock. The tombstone it leaves behind
     * is swept here, which is cheap because the only place a tombstone blocks anything is
     * the head. Tombstones further back are reclaimed as the queue drains past them, and
     * since they still count towards the tenant's cap in the meantime, memory stays bounded
     * by {@code maxQueuedPerTenant} either way (C3).
     */
    private void dropCancelledHead(ArrayDeque<JobId> queue) {
        JobId head;
        while ((head = queue.peekFirst()) != null) {
            JobRecord record = records.get(head);
            if (record != null && record.status() == JobStatus.QUEUED) {
                return;
            }
            queue.pollFirst();
        }
    }

    /** Hands a claimed job to a worker. Must be called with {@code lock} held. */
    private void dispatch(JobRecord record) {
        boolean accepted = ready.offer(record);
        assert accepted : "ready queue is sized to the worker slots and cannot be full";
    }

    // =====================================================================================
    // Workers
    // =====================================================================================

    private void workerLoop() {
        while (true) {
            JobRecord record;
            try {
                record = ready.take();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            runToCompletion(record);
        }
    }

    private void runToCompletion(JobRecord record) {
        JobStatus terminal = JobStatus.SUCCEEDED;
        Throwable failure = null;
        try {
            record.job().run();
        } catch (Throwable t) {
            terminal = JobStatus.FAILED;
            failure = t;
            if (t instanceof InterruptedException) {
                // Do not swallow the interrupt; the pool may be shutting down.
                Thread.currentThread().interrupt();
            }
        }

        // Order matters. The terminal status is published before inFlight drops, so a
        // thread that sees inFlight == 0 under the lock is guaranteed to see every job's
        // final status — that is what makes awaitQuiescence a safe point to assert at.
        record.finish(terminal, failure);
        retainTerminal(record.id());
        workerSlots.release();

        lock.lock();
        try {
            inFlight--;
            signalStateChanged();
        } finally {
            lock.unlock();
        }
    }

    // =====================================================================================
    // Internals
    // =====================================================================================

    private void onClockAdvanced() {
        lock.lock();
        try {
            signalStateChanged();
        } finally {
            lock.unlock();
        }
    }

    /** Must be called with {@code lock} held. */
    private void signalStateChanged() {
        dispatcherWakeup.signalAll();
        quiescenceReached.signalAll();
    }

    /** Must be called with {@code lock} held. */
    private boolean isQuiescent() {
        return inFlight == 0 && !hasStartableWork(clock.nanoTime());
    }

    /** Must be called with {@code lock} held. */
    private boolean hasStartableWork(long now) {
        for (TenantId tenant : tenants) {
            if (isEligible(tenant, now)) {
                return true;
            }
        }
        return false;
    }

    private void register(JobRecord record) {
        records.put(record.id(), record);
    }

    /**
     * Records that {@code id} has reached a terminal state and evicts the oldest terminal
     * records once the retention budget is exceeded, so that a scheduler running for months
     * does not accumulate a status entry per job ever submitted (C3).
     */
    private void retainTerminal(JobId id) {
        terminalOrder.add(id);
        retainedTerminal.incrementAndGet();
        while (retainedTerminal.get() > config.maxRetainedTerminalJobs()) {
            JobId evicted = terminalOrder.poll();
            if (evicted == null) {
                break;
            }
            retainedTerminal.decrementAndGet();
            records.remove(evicted);
        }
    }
}
