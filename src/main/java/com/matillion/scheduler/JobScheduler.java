package com.matillion.scheduler;

import java.time.Duration;

/**
 * Runs jobs from multiple tenants on a fixed pool of workers, without any tenant exceeding
 * its configured rate limit.
 *
 * <p>Every method is safe to call from any thread, and no method blocks on the progress of
 * another tenant's work.
 */
public interface JobScheduler extends AutoCloseable {

    /**
     * Admits {@code job} on behalf of {@code tenant}.
     *
     * <p>Returns as soon as the job has been admitted — either handed to a worker or placed
     * on the tenant's queue. It does not wait for the job to run.
     *
     * @return the handle to use with {@link #cancel} and {@link #status}
     * @throws QueueFullException       if the tenant's queue is at capacity. Thrown
     *                                  immediately; this call never blocks (C3).
     * @throws IllegalArgumentException if {@code tenant} has no configured rate limit
     * @throws IllegalStateException    if the scheduler has been closed
     */
    JobId submit(TenantId tenant, Job job);

    /**
     * Attempts to cancel a job that has not started.
     *
     * @return {@code true} iff this call moved the job from {@code QUEUED} to
     *         {@code CANCELLED}. Returns {@code false} if the job is already running, has
     *         finished, was already cancelled, or is not known to this scheduler — so at
     *         most one call for a given job ever returns {@code true}, and a cancel racing
     *         a worker pickup has exactly one winner (C5).
     */
    boolean cancel(JobId id);

    /**
     * @return the current status of {@code id}
     * @throws UnknownJobException if the id was never issued by this scheduler, or its
     *                             terminal record has been evicted
     */
    JobStatus status(JobId id);

    /**
     * Blocks until the scheduler is <em>quiescent</em>: nothing is running, and every
     * queued job is held back by its tenant's rate limiter rather than by a busy worker.
     *
     * <p>This is the state in which the scheduler cannot make further progress until either
     * the clock advances or new work arrives, which is what makes an assertion about
     * statuses meaningful. It is a condition wait, not a sleep: it returns the instant the
     * condition holds, and {@code timeout} is only a failsafe so a wedged scheduler fails a
     * test instead of hanging it (C2).
     *
     * @return {@code true} if quiescence was reached, {@code false} on timeout
     */
    boolean awaitQuiescence(Duration timeout) throws InterruptedException;

    /** Stops accepting work and shuts the pool down. Idempotent. */
    @Override
    void close();
}
