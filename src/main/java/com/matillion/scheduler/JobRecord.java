package com.matillion.scheduler;

import java.util.concurrent.atomic.AtomicReference;

/**
 * Everything the scheduler knows about one submitted job.
 *
 * <h2>This class is where C5 is enforced</h2>
 * The status is a single {@link AtomicReference}, and every transition out of
 * {@code QUEUED} is a compare-and-set against {@code QUEUED}. There are exactly two
 * such transitions — {@link #tryStart()} (a worker claiming the job) and
 * {@link #tryCancel()} (a caller cancelling it) — so when they race, the hardware
 * decides, and the loser is told it lost. A job therefore cannot start twice, cannot be
 * cancelled after it starts, and cannot run after it is cancelled.
 *
 * <p>No lock is involved. A lock would work too, but it would make the guarantee a
 * property of a locking discipline spread over the scheduler, rather than of two
 * adjacent methods that can be read in one sitting. It would also put the dispatcher's
 * lock on {@code cancel}'s critical path, so cancelling a job would queue behind
 * dispatch decisions for unrelated tenants.
 */
final class JobRecord {

    private final JobId id;
    private final TenantId tenant;
    private final Job job;
    private final AtomicReference<JobStatus> status = new AtomicReference<>(JobStatus.QUEUED);

    private volatile Throwable failure;

    JobRecord(JobId id, TenantId tenant, Job job) {
        this.id = id;
        this.tenant = tenant;
        this.job = job;
    }

    JobId id() {
        return id;
    }

    TenantId tenant() {
        return tenant;
    }

    Job job() {
        return job;
    }

    JobStatus status() {
        return status.get();
    }

    Throwable failure() {
        return failure;
    }

    /**
     * Claims this job for execution.
     *
     * @return {@code true} iff this call moved the job {@code QUEUED -> RUNNING}. Only the
     *         caller that gets {@code true} may run the job body.
     */
    boolean tryStart() {
        return status.compareAndSet(JobStatus.QUEUED, JobStatus.RUNNING);
    }

    /**
     * @return {@code true} iff this call moved the job {@code QUEUED -> CANCELLED}
     */
    boolean tryCancel() {
        return status.compareAndSet(JobStatus.QUEUED, JobStatus.CANCELLED);
    }

    /**
     * Records the outcome of a job this thread successfully claimed via {@link #tryStart()}.
     * Unconditional rather than a compare-and-set: the {@code tryStart} winner is the sole
     * owner of the job from {@code RUNNING} onwards, so there is no contender to lose to.
     */
    void finish(JobStatus terminal, Throwable failure) {
        assert terminal.isTerminal() : terminal + " is not terminal";
        this.failure = failure;
        this.status.set(terminal);
    }

    @Override
    public String toString() {
        return id + "[" + tenant + " " + status.get() + "]";
    }
}
