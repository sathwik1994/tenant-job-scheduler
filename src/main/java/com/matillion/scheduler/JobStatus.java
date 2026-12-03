package com.matillion.scheduler;

/**
 * Lifecycle of a submitted job.
 *
 * <p>Legal transitions (and the only ones the implementation performs):
 * <pre>
 *   QUEUED -> RUNNING   -> SUCCEEDED
 *                       -> FAILED
 *   QUEUED -> CANCELLED
 * </pre>
 *
 * <p>{@code QUEUED} is the only non-terminal state from which more than one transition
 * is possible, which is exactly where the cancel/pickup race lives (C5). Both contenders
 * move the job out of {@code QUEUED} with a single compare-and-set, so exactly one wins.
 *
 * <p>{@code FAILED} is an addition to the four states named in the brief: a job body is
 * arbitrary user code and may throw, and silently reporting that as SUCCEEDED would be a
 * lie. See NOTES.md.
 */
public enum JobStatus {
    QUEUED,
    RUNNING,
    SUCCEEDED,
    FAILED,
    CANCELLED;

    /** @return true if no further transition out of this state is possible. */
    public boolean isTerminal() {
        return this == SUCCEEDED || this == FAILED || this == CANCELLED;
    }
}
